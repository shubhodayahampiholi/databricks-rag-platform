"""
Silver pipeline: bronze_documents -> silver_documents, one row per
doc_id, current state only (no history -- bronze already keeps that).

Reads bronze as a plain batch query, filtered by a watermark
(ingestion_timestamp > MAX(extracted_at) already in silver), not a
streaming read. This used to be a Change Data Feed stream, specifically
to tolerate bronze's non-append SCD2 updates without erroring (a plain
streaming read breaks on those outright). Once off Lakeflow, that whole
mechanism turned out to be unnecessary complexity: silver is a plain
script with full read access to both tables, so a watermark in a column
we already have (extracted_at) gives the same "only what's new since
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

Extraction: three engines, not a library per file type. pdf/docx/pptx
go through ai_parse_document (Databricks-native) or
azure_document_intelligence (Azure-native; currently a documented TODO,
not exercised -- no credentials exist to verify it, not in scope for
now), chosen per team/path via config/extraction.yml -- a regulatory/
compliance requirement in some regions, an extraction-quality preference
in others. xlsx/xls/text go through custom_extraction, the narrow,
explicit exception for formats neither native service covers (confirmed
empirically: ai_parse_document rejects both outright). ai_parse_document
is a SQL function, not a Python library, so it can't share a UDF with
the other two -- the dataframe is routed by resolved method and split
accordingly; see _process_batch.

Cross-run extraction reuse: before running any engine, new content is
checked against silver's own prior SUCCESSFUL extractions by
content_hash (a rename, or a full path move, produces the same hash --
this isn't scoped to "filename changed" specifically, the mechanism
doesn't distinguish the two). Deliberately excludes prior FAILURES from
being reused: a transient failure (an API timeout, say) must still get
a fresh attempt, not be permanently stuck -- only "no successful
extraction exists yet" triggers a real extraction call. Where more than
one successful attempt exists for the same hash (re-extracted over time
under a different engine), the most recent one wins.

Extraction failures are logged to silver_extraction_failures (append-
only -- a real history of attempts, which silver_documents itself
can't give since it's current-state-only) rather than carried as a
sparse error_message column on silver_documents itself.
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
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, ArrayType, IntegerType

from access.utils.scope import directory_scope_expr
from utils.scd1 import apply_scd1
from utils.extraction_config import resolve_extraction_method, load_extraction_config
from utils.extraction_ai_parse_document import apply_ai_parse_document
from utils.custom_extraction import custom_extraction
from utils.extraction_document_intelligence import azure_document_intelligence

# Methods callable from a per-row Python UDF. ai_parse_document is
# deliberately NOT here -- it's a SQL function, not a Python library,
# and gets applied at the DataFrame level instead (see
# apply_ai_parse_document, called directly on its own row subset below).
UDF_METHOD_DISPATCH = {
    "azure_document_intelligence": lambda file_type, content: azure_document_intelligence(content),
    "custom_extraction": lambda file_type, content: custom_extraction(file_type, content),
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

# error_message travels through the computation (needed for the
# failures table) but is deliberately NOT part of SILVER_COLUMNS below
# -- it never lands in silver_documents itself.
EXTRACTION_RESULT_COLUMNS = [
    "extraction_method_used", "extraction_status", "full_text", "sections", "error_message",
]

SILVER_COLUMNS = [
    "doc_id", "source_path", "file_name", "file_type", "content_hash", "is_deleted",
    "directory_scope", "meta_department", "meta_region", "meta_product",
    "extraction_method_used", "extraction_status", "full_text", "sections",
    "file_modification_time", "ingestion_timestamp", "extracted_at",
]

FAILURE_COLUMNS = [
    "doc_id", "source_path", "file_name",
    "extraction_method_used", "extraction_status", "error_message", "extraction_attempted_at",
]


def _make_resolve_method_udf(extraction_config):
    """Routing only -- decides WHICH engine a row needs, doesn't run
    any extraction itself. Needed before the dataframe can be split,
    since ai_parse_document (SQL-level) and the UDF-callable methods
    (azure_document_intelligence, custom_extraction) have to be applied
    to different row subsets, not uniformly to every row."""
    def _resolve(source_path: str, file_type: str):
        decision = resolve_extraction_method(source_path, file_type, extraction_config)
        return decision.method  # None if matched_rule == "none"

    return F.udf(_resolve, StringType())


def _make_udf_extract_udf():
    def _extract_row(method: str, file_type: str, content: bytes):
        extract_fn = UDF_METHOD_DISPATCH.get(method)
        if extract_fn is None:
            return (method, "no_extraction_rule_matched", "", [], f"Unknown method: {method}")

        result = extract_fn(file_type, content)
        sections = [(s.heading, s.text, s.position) for s in result.sections]
        return (method, result.status, result.full_text, sections, result.error_message)

    return F.udf(_extract_row, EXTRACTION_SCHEMA)


def _prior_successful_extractions(spark, silver_table):
    """Most recent successful extraction per content_hash, from
    silver's own committed state -- a plain batch read, no restriction
    on this now that silver is a plain Delta table. Failures are
    excluded on purpose: reusing a failed result would make a
    transient failure permanent, since nothing would ever retry it.

    silver_documents has no error_message column (that lives in
    silver_extraction_failures instead) -- a reused successful
    extraction never has one anyway, so it's added back as a literal
    NULL to match EXTRACTION_RESULT_COLUMNS' shape for the union below."""
    window = Window.partitionBy("content_hash").orderBy(F.col("extracted_at").desc())
    return (
        spark.table(silver_table)
        .filter(F.col("extraction_status") == "success")
        .withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .select("content_hash", "extraction_method_used", "extraction_status", "full_text", "sections")
        .withColumn("error_message", F.lit(None).cast("string"))
    )


def _process_batch(batch_df, bronze_table, silver_table, failures_table, resolve_method_udf, udf_extract_udf, volume_root, meta):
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
    # extraction call.
    distinct_content = extractable.dropDuplicates(["content_hash"]).select(
        "content_hash", "file_type", "source_path", "content"
    )

    # Cross-run reuse: skip extraction entirely for content silver has
    # already successfully extracted before, regardless of path/name.
    prior_success = _prior_successful_extractions(spark, silver_table)
    reusable_results = distinct_content.join(prior_success, "content_hash", "inner").select(
        "content_hash", *EXTRACTION_RESULT_COLUMNS
    )
    needs_extraction = distinct_content.join(prior_success.select("content_hash"), "content_hash", "left_anti")

    # Routing only, not extraction -- decides which of the three engines
    # each distinct piece of content needs, so the dataframe can be
    # split accordingly below. ai_parse_document is a SQL function, not
    # a Python library -- it cannot share a UDF with the other two.
    with_method = needs_extraction.withColumn(
        "_method", resolve_method_udf(F.col("source_path"), F.col("file_type"))
    )

    ai_parse_rows = with_method.filter(F.col("_method") == "ai_parse_document")
    udf_rows = with_method.filter(F.col("_method").isin(*UDF_METHOD_DISPATCH.keys()))
    unmatched_rows = with_method.filter(
        F.col("_method").isNull() | (~F.col("_method").isin("ai_parse_document", *UDF_METHOD_DISPATCH.keys()))
    )

    ai_parse_results = apply_ai_parse_document(ai_parse_rows).select(
        "content_hash", *EXTRACTION_RESULT_COLUMNS
    )
    udf_results = udf_rows.withColumn(
        "extraction", udf_extract_udf(F.col("_method"), F.col("file_type"), F.col("content"))
    ).select("content_hash", *[F.col(f"extraction.{c}").alias(c) for c in EXTRACTION_RESULT_COLUMNS])
    unmatched_results = unmatched_rows.select(
        "content_hash",
        F.col("_method").alias("extraction_method_used"),
        F.lit("no_extraction_rule_matched").alias("extraction_status"),
        F.lit("").alias("full_text"),
        F.lit(None).cast(EXTRACTION_SECTION_SCHEMA).alias("sections"),
        F.lit(None).cast("string").alias("error_message"),
    )

    extraction_results = (
        reusable_results.unionByName(ai_parse_results)
        .unionByName(udf_results)
        .unionByName(unmatched_results)
    )
    extracted_rows = (
        extractable.join(extraction_results, "content_hash", "inner")
        .withColumn("extracted_at", F.current_timestamp())
    )

    skipped_rows = not_extractable
    for c, t in [
        ("extraction_method_used", "string"), ("extraction_status", "string"),
        ("full_text", "string"), ("sections", EXTRACTION_SECTION_SCHEMA), ("error_message", "string"),
    ]:
        skipped_rows = skipped_rows.withColumn(c, F.lit(None).cast(t))
    skipped_rows = skipped_rows.withColumn("extracted_at", F.current_timestamp())

    # Failures: only rows that actually went through an extraction
    # attempt (not deletions or out-of-scope skips) and didn't succeed.
    # Append-only -- a history of attempts over time, not a current-
    # state projection. Shares the same extracted_at/attempted_at value
    # as the corresponding silver_documents row -- one timestamp
    # computed above, not two separate current_timestamp() calls that
    # could drift apart by a few milliseconds.
    failures = (
        extracted_rows.filter(F.col("extraction_status") != "success")
        .withColumnRenamed("extracted_at", "extraction_attempted_at")
        .select(FAILURE_COLUMNS)
    )
    if not failures.isEmpty():
        failures.write.format("delta").mode("append").saveAsTable(failures_table)

    final_df = extracted_rows.unionByName(skipped_rows).select(SILVER_COLUMNS)
    apply_scd1(silver_table, final_df, key_col="doc_id", sequence_col="file_modification_time")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--src-root", required=True)  # consumed above, before imports; re-declared so argparse doesn't reject it
    parser.add_argument("--bronze-table", required=True)
    parser.add_argument("--silver-table", required=True)
    parser.add_argument("--failures-table", required=True)
    parser.add_argument("--source-volume-path", required=True)
    parser.add_argument("--extraction-config-path", required=True)
    parser.add_argument("--source-metadata-path", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()

    extraction_config = load_extraction_config(args.extraction_config_path)
    resolve_method_udf = _make_resolve_method_udf(extraction_config)
    udf_extract_udf = _make_udf_extract_udf()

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
        spark.table(args.silver_table).agg(F.max("extracted_at")).collect()[0][0]
        or datetime.datetime(1970, 1, 1)
    )

    new_bronze_rows = (
        spark.table(args.bronze_table)
        .filter(F.col("valid_to").isNull())
        .filter(F.col("ingestion_timestamp") > F.lit(last_watermark))
    )

    _process_batch(
        new_bronze_rows, args.bronze_table, args.silver_table, args.failures_table,
        resolve_method_udf, udf_extract_udf, args.source_volume_path, meta,
    )


if __name__ == "__main__":
    main()
