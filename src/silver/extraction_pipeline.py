"""
Silver pipeline: bronze_documents -> silver_documents, one row per
doc_id, current state only (no history -- bronze already keeps that).

Reads bronze as a plain batch query, filtered by a watermark
(ingestion_timestamp > MAX(processed_at) already in silver), not a
streaming read. This used to be a Change Data Feed stream, specifically
to tolerate bronze's non-append SCD2 updates without erroring (a plain
streaming read breaks on those outright). Once off Lakeflow, that whole
mechanism turned out to be unnecessary complexity: silver is a plain
script with full read access to both tables, so a watermark in a column
we already have (processed_at) gives the same "only what's new since
last run" result as the streaming checkpoint did, without a checkpoint
location, without delta.enableChangeDataFeed, and without the
checkpoint-to-table-identity coupling that broke twice during schema
testing (DIFFERENT_DELTA_TABLE_READ_BY_STREAMING_SOURCE) -- a watermark
column has no such hidden binding; drop and recreate a table, and it
just reads as whatever's in the fresh one.

This does NOT cover batch-size safety at volume (processing all new
rows discovered since the watermark in one pass, with full file content
per row) -- that's a real, separate gap, tracked as its own follow-up,
not silently solved here.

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
import datetime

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


def _process_batch(batch_df, bronze_table, silver_table, extract_udf, volume_root, meta):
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

    # Watermark: everything in bronze with a newer ingestion_timestamp
    # than the latest thing silver has already processed. NULL (no rows
    # yet, or a freshly recreated table) means "process everything" --
    # handled by defaulting to the epoch rather than skipping the filter,
    # so this stays one code path, not a special-cased first run.
    last_watermark = (
        spark.table(args.silver_table).agg(F.max("processed_at")).collect()[0][0]
        or datetime.datetime(1970, 1, 1)
    )

    new_bronze_rows = (
        spark.table(args.bronze_table)
        .filter(F.col("valid_to").isNull())
        .filter(F.col("ingestion_timestamp") > F.lit(last_watermark))
    )

    _process_batch(new_bronze_rows, args.bronze_table, args.silver_table, extract_udf, args.source_volume_path, meta)


if __name__ == "__main__":
    main()
