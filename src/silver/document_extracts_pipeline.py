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

Watermark: MAX(extracted_at) already in silver_document_extracts.
Candidates are silver_documents rows with parsed_at > watermark --
deliberately NOT filtered to parse_status == "success" at this stage.
That filter comes later, at the insert decision. The reason: this
query's job is "which doc_ids changed state since last run," not "which
doc_ids succeeded." A doc_id that goes success -> failed (same path,
re-parsed, now corrupt) or success -> deleted needs its STALE extract
rows from the earlier successful parse removed -- and because
silver_documents is current-state-only (SCD1), that transition is only
visible by comparing timestamps, never by filtering on the CURRENT
status. Narrowing this query to success-only would mean such a doc_id
is never selected again, and its now-wrong extract rows would never be
cleaned up. See docs/DESIGN.md for the full worked example.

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
import datetime

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from utils.parsing_config import load_parsing_config
from utils.document_extracts import shred_ai_parse_document, shred_sections


def _process_doc_batch(spark, doc_ids, silver_table, extracts_table):
    if not doc_ids:
        return

    # Delete first, for every candidate doc_id, unconditionally -- see
    # module docstring for why this can't be scoped to a status filter.
    DeltaTable.forName(spark, extracts_table).delete(F.col("doc_id").isin(doc_ids))

    successful = (
        spark.table(silver_table)
        .filter(F.col("doc_id").isin(doc_ids))
        .filter(F.col("parse_status") == "success")
    )
    if successful.isEmpty():
        return

    ai_parse_docs = successful.filter(F.col("parsing_method_used") == "ai_parse_document")
    other_docs = successful.filter(F.col("parsing_method_used") != "ai_parse_document")

    extracted = shred_ai_parse_document(ai_parse_docs).unionByName(shred_sections(other_docs))
    if not extracted.isEmpty():
        extracted.write.format("delta").mode("append").saveAsTable(extracts_table)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--src-root", required=True)
    parser.add_argument("--silver-table", required=True)
    parser.add_argument("--extracts-table", required=True)
    parser.add_argument("--parsing-config-path", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    parsing_config = load_parsing_config(args.parsing_config_path)
    batch_size = parsing_config.get("batch_size", 200)

    last_watermark = (
        spark.table(args.extracts_table).agg(F.max("extracted_at")).collect()[0][0]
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
        _process_doc_batch(spark, chunk_ids, args.silver_table, args.extracts_table)


if __name__ == "__main__":
    main()
