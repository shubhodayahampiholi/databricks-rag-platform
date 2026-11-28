"""
silver_documents -> silver_document_extracts, one row per element, not
per document. Reads ONLY silver_documents -- never bronze, never calls
a parsing engine. See utils/document_extracts.py for the shredding and
per-element content_shape/semantic_text rules themselves; this script
is just the incremental orchestration around them, same shape as
parsing_pipeline.py's own main()/batching, deliberately: a separate
job task, so this can be rebuilt from raw_parsed_data anytime the
interpretation rules improve, without re-running parsing_pipeline.py or
re-paying for ai_parse_document.

Candidate selection is a per-doc_id comparison against
pipeline_watermarks (stage = STAGE_NAME), NOT a global
MAX(extracted_at) watermark inequality against this table's own output
-- fixes a real bug caught on review. Two problems with the old
approach, not one:

1. extracted_at is a processing-time value, independent per batch; a
   crash partway through a run could let one surviving batch's
   processing time become the new global watermark, silently excluding
   other, still-pending candidates whose silver_documents.parsed_at
   predates it (the normal case, not an edge case).
2. This stage's output is SPARSE -- a doc_id with parse_status !=
   "success" legitimately produces ZERO rows here. Sourcing candidates
   from this table's own extracted_at (as the original version did)
   meant a doc_id that goes success -> failed/deleted could never be
   reselected at all: zero rows means no extracted_at value anywhere
   for that doc_id, ever, for a filter to match. (silver_documents
   itself doesn't have this problem -- every candidate gets a row there
   regardless of outcome -- which is why parsing_pipeline.py's own fix
   for the same class of bug didn't need a tracking table.)

pipeline_watermarks(stage, doc_id, source_timestamp, checked_at) is
upserted after every batch, for every doc_id in it, regardless of
whether that batch produced any extract rows -- recording "I checked
this doc_id against this parsed_at value" is the whole point, separate
from whether there was content to shred. Comparing each doc_id against
its own prior recorded value (not a cross-doc_id global MAX) is immune
to both problems above.

Processing per doc_id, every time it's selected as a candidate: delete
its existing rows from silver_document_extracts unconditionally, then
insert a fresh set ONLY if parse_status == "success" (checked here,
not in the candidate query above). This is a full delete-then-insert,
not a MERGE -- ai_parse_document assigns element ids per-parse, so they
are not a stable key across a re-parse of a new file version; a keyed
MERGE would orphan rows when an element count shrinks between versions.

Batching: candidate doc_ids (not content) are collected to the driver
and chunked into groups of config.batch_size (same config/parsing.yml
setting parsing_pipeline.py uses -- this is a generic per-run memory
guardrail, not engine-specific), same reasoning as parsing_pipeline.py:
flat memory regardless of how many doc_ids the watermark picks up at
once.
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

from utils.parsing_config import load_parsing_config
from utils.document_extracts import shred_ai_parse_document, shred_sections

STAGE_NAME = "silver_document_extracts"


def _process_doc_batch(spark, doc_ids, silver_table, extracts_table, watermark_table):
    if not doc_ids:
        return

    # Delete first, for every candidate doc_id, unconditionally -- see
    # module docstring for why this can't be scoped to a status filter.
    DeltaTable.forName(spark, extracts_table).delete(F.col("doc_id").isin(doc_ids))

    batch_docs = spark.table(silver_table).filter(F.col("doc_id").isin(doc_ids))
    successful = batch_docs.filter(F.col("parse_status") == "success")

    if not successful.isEmpty():
        ai_parse_docs = successful.filter(F.col("parsing_method_used") == "ai_parse_document")
        other_docs = successful.filter(F.col("parsing_method_used") != "ai_parse_document")
        extracted = shred_ai_parse_document(ai_parse_docs).unionByName(shred_sections(other_docs))
        if not extracted.isEmpty():
            extracted.write.format("delta").mode("append").saveAsTable(extracts_table)

    # Record every candidate in this batch as checked, regardless of
    # whether it produced output rows -- this table's job is tracking
    # "what source state have I already considered," not projecting
    # content, so a doc_id that correctly produces zero extract rows
    # (failed/corrupt/deleted) still needs an entry. Without this, such
    # a doc_id would look "never checked" forever and get reselected as
    # a candidate on every single run.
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
    parser.add_argument("--watermark-table", required=True)
    parser.add_argument("--parsing-config-path", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    parsing_config = load_parsing_config(args.parsing_config_path)
    batch_size = parsing_config.get("batch_size", 200)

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
        _process_doc_batch(spark, chunk_ids, args.silver_table, args.extracts_table, args.watermark_table)


if __name__ == "__main__":
    main()
