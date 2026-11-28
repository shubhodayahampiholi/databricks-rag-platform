"""
silver_document_extracts + silver_documents -> gold_document_chunks.
Reads ONLY those two silver tables -- never bronze, never calls a
parsing engine. See utils/chunking.py for the actual grouping/packing
logic; this script is just the incremental orchestration around it,
same shape as document_extracts_pipeline.py's own main()/batching.

Candidate selection is a per-doc_id comparison against
pipeline_watermarks (stage = STAGE_NAME) against silver_documents'
parsed_at -- NOT silver_document_extracts.extracted_at, and NOT a
global MAX watermark inequality. Two bugs caught on review, fixed
together, since they're the same root cause one layer apart:

1. A doc_id that goes success -> deleted or success -> failed has ALL
   its extract rows deleted by document_extracts_pipeline.py, leaving
   ZERO rows in silver_document_extracts for any extracted_at-based
   filter to ever match again -- sourcing candidates from there (the
   original version of this script did exactly that) meant such a
   doc_id could never be reselected, and its gold chunks orphaned
   permanently. Confirmed live: deleting a real test file left its
   chunk sitting in gold_document_chunks forever, before this fix.
2. Even sourced from silver_documents.parsed_at, a global
   MAX(created_at) watermark is corruptible by a crash partway through
   a run: one surviving batch's processing time can exceed other,
   still-pending candidates' parsed_at (set earlier, in a prior job
   stage), silently dropping them on retry. pipeline_watermarks fixes
   this the same way document_extracts_pipeline.py's own tracking table
   does -- compare each doc_id against its own prior recorded value,
   never a cross-doc_id global MAX.

pipeline_watermarks is upserted after every batch, for every doc_id in
it, regardless of whether that batch produced any chunk rows --
recording "I checked this doc_id against this parsed_at value" is the
point, separate from whether there was anything to chunk.

Processing per doc_id, every time it's selected as a candidate: delete
its existing rows from gold_document_chunks unconditionally, then
rebuild from CURRENT extracts rows. Full delete-then-insert, not a
MERGE -- chunk membership isn't a stable key across a re-parse any more
than element_id is (see utils/chunking.py and docs/DESIGN.md).

Batching: candidate doc_ids (not content) are collected to the driver
and chunked into groups of config.batch_size (src/gold/config/chunking.yml
-- gold's own config, not reused from silver's parsing.yml, same
pattern as bronze/silver each having their own). Same reasoning as
every other stage in this pipeline: flat memory regardless of how many
doc_ids the watermark picks up at once.
"""
import sys

if "--src-root" in sys.argv:
    _src_root = sys.argv[sys.argv.index("--src-root") + 1]
    if _src_root not in sys.path:
        sys.path.insert(0, _src_root)

import argparse

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from utils.chunking import chunk_documents, load_chunking_config

STAGE_NAME = "gold_document_chunks"


def _process_doc_batch(spark, doc_ids, silver_table, extracts_table, gold_table, watermark_table, max_chunk_chars):
    if not doc_ids:
        return

    DeltaTable.forName(spark, gold_table).delete(F.col("doc_id").isin(doc_ids))

    # content_hash deliberately excluded here -- silver_document_extracts
    # already carries its own (ambiguous otherwise: both tables have a
    # column by this name, and joining on doc_id alone doesn't dedupe it).
    batch_docs = (
        spark.table(silver_table)
        .filter(F.col("doc_id").isin(doc_ids))
        .select(
            "doc_id", "source_path", "file_name", "file_type", "directory_scope",
            "meta_department", "meta_region", "meta_product", "parsed_at",
        )
    )

    extracts = spark.table(extracts_table).filter(F.col("doc_id").isin(doc_ids))
    if not extracts.isEmpty():
        joined = extracts.join(batch_docs.drop("parsed_at"), "doc_id", "inner")
        if not joined.isEmpty():
            chunks = chunk_documents(joined, max_chunk_chars)
            if not chunks.isEmpty():
                chunks.write.format("delta").mode("append").saveAsTable(gold_table)

    # Record every candidate in this batch as checked, regardless of
    # whether it produced output rows -- same reasoning as
    # document_extracts_pipeline.py's identical update: a doc_id that
    # correctly produces zero gold chunks (no success, or deleted)
    # still needs an entry, or it looks "never checked" forever.
    watermark_updates = (
        batch_docs.select("doc_id", F.col("parsed_at").alias("source_timestamp"))
        .withColumn("stage", F.lit(STAGE_NAME))
        .withColumn("checked_at", F.current_timestamp())
    )
    (
        DeltaTable.forName(spark, watermark_table).alias("t")
        .merge(watermark_updates.alias("s"), "t.stage = s.stage AND t.doc_id = s.doc_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--src-root", required=True)
    parser.add_argument("--silver-table", required=True)
    parser.add_argument("--extracts-table", required=True)
    parser.add_argument("--gold-table", required=True)
    parser.add_argument("--watermark-table", required=True)
    parser.add_argument("--chunking-config-path", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    config = load_chunking_config(args.chunking_config_path)
    batch_size = config.get("batch_size", 200)
    max_chunk_chars = config.get("max_chunk_chars", 1600)

    tracked = (
        spark.table(args.watermark_table)
        .filter(F.col("stage") == STAGE_NAME)
        .select("doc_id", F.col("source_timestamp").alias("_last_checked"))
    )
    candidate_ids = [
        row.doc_id for row in
        spark.table(args.silver_table)
        .join(tracked, "doc_id", "left")
        .filter(
            F.col("_last_checked").isNull()
            | (F.col("parsed_at") > F.col("_last_checked"))
        )
        .select("doc_id")
        .collect()
    ]

    for i in range(0, len(candidate_ids), batch_size):
        chunk_ids = candidate_ids[i:i + batch_size]
        _process_doc_batch(
            spark, chunk_ids, args.silver_table, args.extracts_table, args.gold_table,
            args.watermark_table, max_chunk_chars,
        )


if __name__ == "__main__":
    main()
