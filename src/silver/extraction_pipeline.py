"""
Silver pipeline: bronze_documents -> silver_documents, one row per
doc_id, current state only (no history -- bronze already keeps that).

Reads bronze incrementally via Delta Change Data Feed, not a plain
streaming read: bronze's own SCD2 merge constantly performs non-append
updates (closing out superseded rows), which a plain Structured
Streaming read of a Delta table rejects outright (confirmed empirically
in the Lakeflow-based version of this pipeline). CDF is specifically
built to expose row-level updates as proper incremental events, which is
exactly what's needed here. The feed is filtered to _change_type IN
('insert', 'update_postimage') AND valid_to IS NULL -- i.e. only rows
that just BECAME the current version of a path; the "close out the old
row" half of every update is deliberately excluded, since re-processing
a row that just stopped being current would mean extracting content
that's no longer relevant.

Run as a Databricks Job task (spark_python_task), not a notebook -- same
reasoning as bronze/volume_to_bronze_ingestion.py.

Deletion suppression: a deletion for a doc_id silver has never known to
be alive is dropped before being written -- nothing to clean up if
nothing was ever known. Answered from bronze's full history (a plain
batch read -- bronze is a plain Delta table now, so there's no
restriction on reading it however needed).
"""
import sys

# Must happen before importing `access` below (a sibling package of
# this file's own directory, not reachable via whatever Databricks adds
# to sys.path automatically for a spark_python_task -- confirmed
# empirically that neither __file__ nor sys.path[0] give a reliable
# answer here). Parsed directly from sys.argv since this has to run
# before argparse and before the imports that need it -- --src-root is
# ${workspace.file_path}/src, passed explicitly by the job (see
# resources/rag_pipeline_job.yml), not derived from introspection.
if "--src-root" in sys.argv:
    _src_root = sys.argv[sys.argv.index("--src-root") + 1]
    if _src_root not in sys.path:
        sys.path.insert(0, _src_root)

import argparse
import os

import yaml
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, ArrayType, IntegerType

from access.utils.scope import directory_scope_expr
from utils.scd1 import apply_scd1
from utils.extraction_config import resolve_extraction_method, load_extraction_config
from utils.extraction_methods import (
    pymupdf_standard, python_docx_standard, openpyxl_standard, plain_text_decode,
)
from utils.extraction_ocr import azure_document_intelligence_ocr

METHOD_DISPATCH = {
    "pymupdf_standard": lambda content: pymupdf_standard(content),
    "python_docx_standard": lambda content: python_docx_standard(content),
    "openpyxl_standard": lambda content: openpyxl_standard(content),
    "plain_text_decode": lambda content: plain_text_decode(content),
    "azure_document_intelligence_ocr": lambda content: azure_document_intelligence_ocr(content),
}

EXTRACTION_SECTION_SCHEMA = ArrayType(StructType([
    StructField("heading", StringType()),
    StructField("text", StringType()),
    StructField("position", IntegerType()),
]))

EXTRACTION_SCHEMA = StructType([
    StructField("extraction_method_used", StringType()),
    StructField("extraction_status", StringType()),
    StructField("full_text", StringType()),
    StructField("sections", EXTRACTION_SECTION_SCHEMA),
    StructField("error_message", StringType()),
])

EXTRACTION_RESULT_COLUMNS = [
    "extraction_method_used", "extraction_status", "full_text", "sections", "error_message",
]

SILVER_COLUMNS = [
    "doc_id", "source_path", "file_name", "file_type", "content_hash", "is_deleted",
    "directory_scope", "meta_department", "meta_region", "meta_product",
    *EXTRACTION_RESULT_COLUMNS,
    "file_modification_time", "ingestion_timestamp", "processed_at",
]


def _make_extract_udf(extraction_config):
    def _extract_row(source_path: str, file_type: str, content: bytes):
        decision = resolve_extraction_method(source_path, file_type, extraction_config)
        if decision.matched_rule == "none":
            return (None, "no_extraction_rule_matched", "", [], None)

        extract_fn = METHOD_DISPATCH.get(decision.method)
        if extract_fn is None:
            return (decision.method, "no_extraction_rule_matched", "", [], f"Unknown method: {decision.method}")

        result = extract_fn(content)
        sections = [(s.heading, s.text, s.position) for s in result.sections]
        return (decision.method, result.status, result.full_text, sections, result.error_message)

    return F.udf(_extract_row, EXTRACTION_SCHEMA)


def _process_batch(batch_df, _batch_id, bronze_table, silver_table, extract_udf, volume_root, meta):
    if batch_df.isEmpty():
        return

    spark = batch_df.sparkSession
    deletions = batch_df.filter(F.col("is_deleted"))
    captures = batch_df.filter(~F.col("is_deleted"))

    if not deletions.isEmpty():
        ever_alive = (
            spark.table(bronze_table)
            .filter(~F.col("is_deleted"))
            .select("doc_id")
            .distinct()
        )
        deletions = deletions.join(ever_alive, "doc_id", "left_semi")

    relevant = captures.unionByName(deletions)
    if relevant.isEmpty():
        return

    with_scope = relevant.withColumn(
        "directory_scope", directory_scope_expr(F.col("source_path"), volume_root)
    ).withColumn("meta_department", F.lit(meta["department"])) \
     .withColumn("meta_region", F.lit(meta["region"])) \
     .withColumn("meta_product", F.lit(meta["product"]))

    extractable = with_scope.filter((~F.col("is_deleted")) & F.col("in_scope"))
    not_extractable = with_scope.filter(F.col("is_deleted") | (~F.col("in_scope")))

    # Dedup within this batch only -- two new paths with identical
    # content arriving together shouldn't each trigger their own
    # extraction call. Cross-run dedup against already-extracted content
    # isn't implemented -- see project history for why (it would need
    # reading silver's own committed state, same shape of problem CDF
    # was introduced to solve for reading bronze, but silver has no
    # equivalent "different pipeline's table" escape hatch for its own
    # data).
    distinct_content = extractable.dropDuplicates(["content_hash"]).select(
        "content_hash", "file_type", "source_path", "content"
    )
    extraction_results = distinct_content.withColumn(
        "extraction", extract_udf(F.col("source_path"), F.col("file_type"), F.col("content"))
    ).select("content_hash", *[F.col(f"extraction.{c}").alias(c) for c in EXTRACTION_RESULT_COLUMNS])
    extracted_rows = extractable.join(extraction_results, "content_hash", "inner")

    skipped_rows = not_extractable
    for c, t in [
        ("extraction_method_used", "string"), ("extraction_status", "string"),
        ("full_text", "string"), ("sections", EXTRACTION_SECTION_SCHEMA), ("error_message", "string"),
    ]:
        skipped_rows = skipped_rows.withColumn(c, F.lit(None).cast(t))

    final_df = (
        extracted_rows.unionByName(skipped_rows)
        .withColumn("processed_at", F.current_timestamp())
        .select(SILVER_COLUMNS)
    )

    apply_scd1(silver_table, final_df, key_col="doc_id", sequence_col="file_modification_time")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--src-root", required=True)  # consumed above, before imports; re-declared so argparse doesn't reject it
    parser.add_argument("--bronze-table", required=True)
    parser.add_argument("--silver-table", required=True)
    parser.add_argument("--source-volume-path", required=True)
    parser.add_argument("--extraction-config-path", required=True)
    parser.add_argument("--source-metadata-path", required=True)
    parser.add_argument("--checkpoint-location", required=True)
    # Conservative defaults -- not measured against this workload's real
    # file-size distribution. bronze_documents' `content` column means
    # each CDF row carries full file bytes, same memory concern as
    # Auto Loader's binaryFile reads in bronze -- tune after watching a
    # real run's memory/time profile, especially at 28K+ files.
    parser.add_argument("--max-files-per-trigger", type=int, default=500)
    parser.add_argument("--max-bytes-per-trigger", default="2g")
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()

    extraction_config = load_extraction_config(args.extraction_config_path)
    extract_udf = _make_extract_udf(extraction_config)

    with open(args.source_metadata_path) as f:
        source_metadata = yaml.safe_load(f) or {}
    meta = {
        "department": source_metadata.get("meta_department"),
        "region": source_metadata.get("meta_region"),
        "product": source_metadata.get("meta_product"),
    }

    bronze_changes = (
        spark.readStream.format("delta")
        .option("readChangeFeed", "true")
        .option("maxFilesPerTrigger", args.max_files_per_trigger)
        .option("maxBytesPerTrigger", args.max_bytes_per_trigger)
        .table(args.bronze_table)
        .filter(F.col("_change_type").isin("insert", "update_postimage") & F.col("valid_to").isNull())
    )

    (
        bronze_changes.writeStream
        .foreachBatch(
            lambda df, bid: _process_batch(
                df, bid, args.bronze_table, args.silver_table, extract_udf, args.source_volume_path, meta
            )
        )
        .option("checkpointLocation", args.checkpoint_location)
        .trigger(availableNow=True)
        .start()
        .awaitTermination()
    )


if __name__ == "__main__":
    main()
