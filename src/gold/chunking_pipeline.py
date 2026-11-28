"""
silver_document_extracts + silver_documents -> gold_document_chunks.
Reads ONLY those two silver tables -- never bronze, never calls a
parsing engine. See utils/chunking.py for the actual grouping/packing
logic; this script is just the incremental orchestration around it,
same shape as document_extracts_pipeline.py's own main()/batching.

Watermark: MAX(created_at) already in gold_document_chunks. Candidates
are silver_documents rows with parsed_at > watermark -- deliberately
NOT sourced from silver_document_extracts.extracted_at, and NOT
filtered to any extracts-side condition. This mirrors
document_extracts_pipeline.py's own candidate query exactly, one hop
downstream, for the same reason: a doc_id that goes success -> deleted
or success -> failed has ALL its extract rows deleted by the previous
stage, leaving ZERO rows in silver_document_extracts for any
extracted_at-based filter to ever match again -- a real bug caught on
review, not a hypothetical. Sourcing candidates from
silver_document_extracts would mean such a doc_id can never be
reselected, and its now-orphaned gold chunks would never be cleaned up.
_process_doc_batch's own delete-then-insert already handles the
zero-extract-rows case correctly (the delete runs before the empty
check) -- the fix only needed to change which table decides who's a
candidate.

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
import datetime

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from utils.chunking import chunk_documents, load_chunking_config


def _process_doc_batch(spark, doc_ids, silver_table, extracts_table, gold_table, max_chunk_chars):
    if not doc_ids:
        return

    DeltaTable.forName(spark, gold_table).delete(F.col("doc_id").isin(doc_ids))

    extracts = spark.table(extracts_table).filter(F.col("doc_id").isin(doc_ids))
    if extracts.isEmpty():
        return

    # content_hash deliberately excluded here -- silver_document_extracts
    # already carries its own (ambiguous otherwise: both tables have a
    # column by this name, and joining on doc_id alone doesn't dedupe it).
    docs = (
        spark.table(silver_table)
        .filter(F.col("doc_id").isin(doc_ids))
        .select(
            "doc_id", "source_path", "file_name", "file_type", "directory_scope",
            "meta_department", "meta_region", "meta_product",
        )
    )

    joined = extracts.join(docs, "doc_id", "inner")
    if joined.isEmpty():
        return

    chunks = chunk_documents(joined, max_chunk_chars)
    if not chunks.isEmpty():
        chunks.write.format("delta").mode("append").saveAsTable(gold_table)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--src-root", required=True)
    parser.add_argument("--silver-table", required=True)
    parser.add_argument("--extracts-table", required=True)
    parser.add_argument("--gold-table", required=True)
    parser.add_argument("--chunking-config-path", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    config = load_chunking_config(args.chunking_config_path)
    batch_size = config.get("batch_size", 200)
    max_chunk_chars = config.get("max_chunk_chars", 1600)

    last_watermark = (
        spark.table(args.gold_table).agg(F.max("created_at")).collect()[0][0]
        or datetime.datetime(1970, 1, 1)
    )

    candidate_ids = [
        row.doc_id for row in
        spark.table(args.silver_table)
        .filter(F.col("parsed_at") > F.lit(last_watermark))
        .select("doc_id")
        .collect()
    ]

    for i in range(0, len(candidate_ids), batch_size):
        chunk_ids = candidate_ids[i:i + batch_size]
        _process_doc_batch(
            spark, chunk_ids, args.silver_table, args.extracts_table, args.gold_table, max_chunk_chars,
        )


if __name__ == "__main__":
    main()
