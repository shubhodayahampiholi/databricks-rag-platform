"""
Silver pipeline: bronze_documents -> silver_documents, one row per
doc_id, current state only (no history -- bronze already keeps that).

"Parsing" here means running one of three engines to get raw content
out of a file -- a distinct concept from "extraction," which is the
separate, downstream step (document_extracts_pipeline.py) that shreds
a successful parse's raw_parsed_data into retrieval-ready elements.
Keeping these as two different words, not interchangeable, is
deliberate -- see docs/DESIGN.md, Silver Layer.

Reads bronze as a plain batch query, not a streaming read. This used to
be a Change Data Feed stream, specifically to tolerate bronze's
non-append SCD2 updates without erroring (a plain streaming read breaks
on those outright). Once off Lakeflow, that whole mechanism turned out
to be unnecessary complexity: silver is a plain script with full read
access to both tables, so a per-doc_id comparison against a column we
already have (ingestion_timestamp) gives the same "only what's new
since last run" result as the streaming checkpoint did, without a
checkpoint location, without delta.enableChangeDataFeed, and without
the checkpoint-to-table-identity coupling that broke twice during
schema testing (DIFFERENT_DELTA_TABLE_READ_BY_STREAMING_SOURCE).

Candidate selection is a per-doc_id comparison (bronze's current
ingestion_timestamp against silver's own last-recorded one for that
doc_id, via a left join), NOT a global MAX(parsed_at) watermark
inequality -- fixes a real bug caught on review: parsed_at is a
processing-time value, set independently per batch, while
ingestion_timestamp is a source-side value normally set long before any
processing run starts. A blind MAX-based watermark is only safe if a
run is all-or-nothing; since batches commit independently here, a crash
partway through a run could let one surviving batch's processing time
become the new global watermark, silently excluding other, still-
pending candidates whose source timestamp predates it -- which is the
*normal* case, not an edge case. Comparing each doc_id against its own
prior value is immune to this: one doc_id's batch can never affect
another's candidacy.

Batching: candidate doc_ids (not content -- just the key and the two
columns needed to compute the candidate set) are collected to the
driver and chunked into groups of config.batch_size (default 200).
Each chunk is then re-read from bronze (full rows, including content)
and run through _process_batch independently, with its own SCD1 merge.
This keeps memory flat regardless of how many rows the watermark picks
up at once -- an initial 28K-file backfill processes in ~140 batches of
200 within one job run, not one all-at-once dataframe operation over
every new row's full binary content.

Oversized-file skip: files above config.max_file_size_mb (default 100)
never reach any parsing engine -- they're written straight to
silver_documents with parse_status "SKIPPED_MAX_SIZE" and zero parsing
cost, and also logged to silver_parse_failures (not a parse failure,
but silver_documents being current-state-only would otherwise lose the
fact a file was ever skipped the moment it's later reconsidered). The
watermark alone would keep such a file from ever being looked at again
once its parsed_at is set -- which is correct until an operator raises
max_file_size_mb, at which point previously-skipped files that now fit
must become eligible again regardless of watermark. That's handled by
a second candidate query in main() (reconsidered_ids) run every time,
not by special-casing a config change.

Deletion suppression: a deletion for a doc_id silver has never known to
be alive is dropped before being written -- nothing to clean up if
nothing was ever known. Answered from bronze's full history (a plain
batch read -- bronze is a plain Delta table now, so there's no
restriction on reading it however needed).

Parsing: three engines, not a library per file type. pdf/docx/pptx go
through ai_parse_document (Databricks-native) or
azure_document_intelligence (Azure-native; currently a documented TODO,
not exercised -- no credentials exist to verify it, not in scope for
now), chosen per team/path via config/parsing.yml -- a regulatory/
compliance requirement in some regions, a parsing-quality preference in
others. xlsx/xls/text go through custom_parsing, the narrow, explicit
exception for formats neither native service covers (confirmed
empirically: ai_parse_document rejects both outright). ai_parse_document
is a SQL function, not a Python library, so it can't share a UDF with
the other two -- the dataframe is routed by resolved method and split
accordingly; see _process_batch.

raw_parsed_data: ai_parse_document's full VARIANT response is carried
through to silver_documents verbatim (see
utils/parsing_ai_parse_document.py) -- NULL for the UDF-based engines,
which never produce one. This is the source-of-truth preservation that
lets full_text/sections -- and, properly, silver_document_extracts -- be
derived later without re-running the parser.

Cross-run parsing reuse: before running any engine, new content is
checked against silver's own prior SUCCESSFUL parses by content_hash (a
rename, or a full path move, produces the same hash -- this isn't
scoped to "filename changed" specifically, the mechanism doesn't
distinguish the two). Deliberately excludes prior FAILURES from being
reused: a transient failure (an API timeout, say) must still get a
fresh attempt, not be permanently stuck -- only "no successful parse
exists yet" triggers a real engine call. Where more than one successful
attempt exists for the same hash (re-parsed over time under a different
engine), the most recent one wins, raw_parsed_data included.

Parse failures are logged to silver_parse_failures (append-only -- a
real history of attempts, which silver_documents itself can't give
since it's current-state-only) rather than carried as a sparse
error_message column on silver_documents itself.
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

import yaml
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, ArrayType, IntegerType

from access.utils.scope import directory_scope_expr
from utils.scd1 import apply_scd1
from utils.parsing_config import resolve_parsing_method, load_parsing_config
from utils.parsing_ai_parse_document import apply_ai_parse_document
from utils.custom_parsing import custom_parsing
from utils.parsing_document_intelligence import azure_document_intelligence

# Methods callable from a per-row Python UDF. ai_parse_document is
# deliberately NOT here -- it's a SQL function, not a Python library,
# and gets applied at the DataFrame level instead (see
# apply_ai_parse_document, called directly on its own row subset below).
UDF_METHOD_DISPATCH = {
    "azure_document_intelligence": lambda file_type, content: azure_document_intelligence(content),
    "custom_parsing": lambda file_type, content: custom_parsing(file_type, content),
}

PARSING_SECTION_SCHEMA = ArrayType(StructType([
    StructField("heading", StringType()),
    StructField("text", StringType()),
    StructField("position", IntegerType()),
]))

# Shape a Python UDF can actually return -- raw_parsed_data (VARIANT) is
# deliberately not part of this; the UDF-based engines never produce one,
# so it's added as a literal NULL at the DataFrame level instead (see
# udf_results below), same way unmatched_results does.
PARSING_SCHEMA = StructType([
    StructField("parsing_method_used", StringType()),
    StructField("parse_status", StringType()),
    StructField("full_text", StringType()),
    StructField("sections", PARSING_SECTION_SCHEMA),
    StructField("error_message", StringType()),
])
PARSING_UDF_COLUMNS = ["parsing_method_used", "parse_status", "full_text", "sections", "error_message"]

# error_message travels through the computation (needed for the
# failures table) but is deliberately NOT part of SILVER_COLUMNS below
# -- it never lands in silver_documents itself.
PARSING_RESULT_COLUMNS = [
    "parsing_method_used", "parse_status", "full_text", "sections", "error_message", "raw_parsed_data",
]

SILVER_COLUMNS = [
    "doc_id", "source_path", "file_name", "file_type", "content_hash", "is_deleted",
    "directory_scope", "meta_department", "meta_region", "meta_product",
    "parsing_method_used", "parse_status", "full_text", "sections", "raw_parsed_data",
    "file_modification_time", "ingestion_timestamp", "parsed_at",
]

FAILURE_COLUMNS = [
    "doc_id", "source_path", "file_name",
    "parsing_method_used", "parse_status", "error_message", "parsed_at",
]


def _make_resolve_method_udf(parsing_config):
    """Routing only -- decides WHICH engine a row needs, doesn't run
    any parsing itself. Needed before the dataframe can be split,
    since ai_parse_document (SQL-level) and the UDF-callable methods
    (azure_document_intelligence, custom_parsing) have to be applied
    to different row subsets, not uniformly to every row."""
    def _resolve(source_path: str, file_type: str):
        decision = resolve_parsing_method(source_path, file_type, parsing_config)
        return decision.method  # None if matched_rule == "none"

    return F.udf(_resolve, StringType())


def _make_udf_parse_udf():
    def _parse_row(method: str, file_type: str, content: bytes):
        parse_fn = UDF_METHOD_DISPATCH.get(method)
        if parse_fn is None:
            return (method, "no_extraction_rule_matched", "", [], f"Unknown method: {method}")

        result = parse_fn(file_type, content)
        sections = [(s.heading, s.text, s.position) for s in result.sections]
        return (method, result.status, result.full_text, sections, result.error_message)

    return F.udf(_parse_row, PARSING_SCHEMA)


def _prior_successful_parses(spark, silver_table):
    """Most recent successful parse per content_hash, from silver's own
    committed state -- a plain batch read, no restriction on this now
    that silver is a plain Delta table. Failures are excluded on
    purpose: reusing a failed result would make a transient failure
    permanent, since nothing would ever retry it.

    raw_parsed_data is carried forward too -- a reused parse is the
    same ai_parse_document output as before, not a fresh one, so
    there's nothing to null out. silver_documents has no error_message
    column (that lives in silver_parse_failures instead) -- a reused
    successful parse never has one anyway, so it's added back as a
    literal NULL to match PARSING_RESULT_COLUMNS' shape for the union
    below."""
    window = Window.partitionBy("content_hash").orderBy(F.col("parsed_at").desc())
    return (
        spark.table(silver_table)
        .filter(F.col("parse_status") == "success")
        .withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .select("content_hash", "parsing_method_used", "parse_status", "full_text", "sections", "raw_parsed_data")
        .withColumn("error_message", F.lit(None).cast("string"))
    )


def _process_batch(
    batch_df, bronze_table, silver_table, failures_table,
    resolve_method_udf, udf_parse_udf, volume_root, meta, max_file_size_bytes,
):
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

    in_scope_live = with_scope.filter((~F.col("is_deleted")) & F.col("in_scope"))
    not_extractable = with_scope.filter(F.col("is_deleted") | (~F.col("in_scope")))

    # Zero wasted compute on oversized files: split out before anything
    # touches a parsing engine, not filtered after the fact.
    oversized = in_scope_live.filter(F.col("file_size") > F.lit(max_file_size_bytes))
    parseable = in_scope_live.filter(F.col("file_size") <= F.lit(max_file_size_bytes))

    # Dedup within this batch only -- two new paths with identical
    # content arriving together shouldn't each trigger their own
    # parse call.
    distinct_content = parseable.dropDuplicates(["content_hash"]).select(
        "content_hash", "file_type", "source_path", "content"
    )

    # Cross-run reuse: skip parsing entirely for content silver has
    # already successfully parsed before, regardless of path/name.
    prior_success = _prior_successful_parses(spark, silver_table)
    reusable_results = distinct_content.join(prior_success, "content_hash", "inner").select(
        "content_hash", *PARSING_RESULT_COLUMNS
    )
    needs_parsing = distinct_content.join(prior_success.select("content_hash"), "content_hash", "left_anti")

    # Routing only, not parsing -- decides which of the three engines
    # each distinct piece of content needs, so the dataframe can be
    # split accordingly below. ai_parse_document is a SQL function, not
    # a Python library -- it cannot share a UDF with the other two.
    with_method = needs_parsing.withColumn(
        "_method", resolve_method_udf(F.col("source_path"), F.col("file_type"))
    )

    ai_parse_rows = with_method.filter(F.col("_method") == "ai_parse_document")
    udf_rows = with_method.filter(F.col("_method").isin(*UDF_METHOD_DISPATCH.keys()))
    unmatched_rows = with_method.filter(
        F.col("_method").isNull() | (~F.col("_method").isin("ai_parse_document", *UDF_METHOD_DISPATCH.keys()))
    )

    ai_parse_results = apply_ai_parse_document(ai_parse_rows).select(
        "content_hash", *PARSING_RESULT_COLUMNS
    )
    udf_results = (
        udf_rows.withColumn(
            "parse_result", udf_parse_udf(F.col("_method"), F.col("file_type"), F.col("content"))
        )
        .select("content_hash", *[F.col(f"parse_result.{c}").alias(c) for c in PARSING_UDF_COLUMNS])
        .withColumn("raw_parsed_data", F.expr("CAST(NULL AS VARIANT)"))
    )
    unmatched_results = unmatched_rows.select(
        "content_hash",
        F.col("_method").alias("parsing_method_used"),
        F.lit("no_extraction_rule_matched").alias("parse_status"),
        F.lit("").alias("full_text"),
        F.lit(None).cast(PARSING_SECTION_SCHEMA).alias("sections"),
        F.lit(None).cast("string").alias("error_message"),
        F.expr("CAST(NULL AS VARIANT)").alias("raw_parsed_data"),
    )

    parsing_results = (
        reusable_results.unionByName(ai_parse_results)
        .unionByName(udf_results)
        .unionByName(unmatched_results)
    )
    parsed_rows = (
        parseable.join(parsing_results, "content_hash", "inner")
        .withColumn("parsed_at", F.current_timestamp())
    )

    skipped_rows = not_extractable
    for c, t in [
        ("parsing_method_used", "string"), ("parse_status", "string"),
        ("full_text", "string"), ("sections", PARSING_SECTION_SCHEMA),
        ("error_message", "string"), ("raw_parsed_data", "variant"),
    ]:
        skipped_rows = skipped_rows.withColumn(c, F.lit(None).cast(t))
    skipped_rows = skipped_rows.withColumn("parsed_at", F.current_timestamp())

    oversized_rows = oversized
    for c, t in [
        ("parsing_method_used", "string"),
        ("full_text", "string"), ("sections", PARSING_SECTION_SCHEMA),
        ("error_message", "string"), ("raw_parsed_data", "variant"),
    ]:
        oversized_rows = oversized_rows.withColumn(c, F.lit(None).cast(t))
    oversized_rows = (
        oversized_rows
        .withColumn("parse_status", F.lit("SKIPPED_MAX_SIZE"))
        .withColumn("parsed_at", F.current_timestamp())
    )

    # Failures: everything that did NOT end in success, excluding plain
    # deletions/out-of-scope skips (those were never a document worth
    # parsing in the first place, so there's no attempt to log). This
    # includes SKIPPED_MAX_SIZE -- it isn't a parse failure, but
    # silver_documents is current-state-only, so without a row here the
    # fact that a file was ever skipped for size is silently lost the
    # moment it's later reconsidered (file shrinks, or max_file_size_mb
    # is raised) and reprocessed. The table's actual job is preserving
    # history current-state-only silver_documents can't -- that applies
    # to this outcome exactly as much as to corrupt/empty/
    # no_extraction_rule_matched. Append-only, not a current-state
    # projection. Shares the same parsed_at value as the corresponding
    # silver_documents row -- one timestamp computed above per row set,
    # not separate current_timestamp() calls that could drift apart by
    # a few milliseconds.
    failures = (
        parsed_rows.filter(F.col("parse_status") != "success").select(FAILURE_COLUMNS)
        .unionByName(oversized_rows.select(FAILURE_COLUMNS))
    )
    if not failures.isEmpty():
        failures.write.format("delta").mode("append").saveAsTable(failures_table)

    final_df = (
        parsed_rows.unionByName(skipped_rows)
        .unionByName(oversized_rows)
        .select(SILVER_COLUMNS)
    )
    apply_scd1(silver_table, final_df, key_col="doc_id", sequence_col="file_modification_time")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--src-root", required=True)  # consumed above, before imports; re-declared so argparse doesn't reject it
    parser.add_argument("--bronze-table", required=True)
    parser.add_argument("--silver-table", required=True)
    parser.add_argument("--failures-table", required=True)
    parser.add_argument("--source-volume-path", required=True)
    parser.add_argument("--parsing-config-path", required=True)
    parser.add_argument("--source-metadata-path", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()

    parsing_config = load_parsing_config(args.parsing_config_path)
    resolve_method_udf = _make_resolve_method_udf(parsing_config)
    udf_parse_udf = _make_udf_parse_udf()
    batch_size = parsing_config.get("batch_size", 200)
    max_file_size_bytes = parsing_config.get("max_file_size_mb", 100) * 1024 * 1024

    with open(args.source_metadata_path) as f:
        source_metadata = yaml.safe_load(f) or {}
    meta = {
        "department": source_metadata.get("meta_department"),
        "region": source_metadata.get("meta_region"),
        "product": source_metadata.get("meta_product"),
    }

    # Per-doc_id comparison against silver's own recorded
    # ingestion_timestamp, not a global MAX(parsed_at) watermark -- fixes
    # a real bug caught on review: parsed_at is a processing-time value,
    # set independently per batch; if a run commits some batches and
    # crashes before the rest, the surviving batch's processing time can
    # exceed other, still-pending candidates' ingestion_timestamp (a
    # source-side value, normally set long before any processing run
    # starts), silently dropping them forever on retry. silver_documents
    # already carries its own ingestion_timestamp for every candidate it
    # has ever seen (every candidate gets a row: success, failure, skip,
    # or delete), so no separate tracking table is needed here -- unlike
    # document_extracts_pipeline.py/chunking_pipeline.py, whose output is
    # sparse (a doc_id can legitimately produce zero rows), which use
    # pipeline_watermarks instead. NULL on the left join (no silver row
    # yet, or a freshly recreated table) means "process this doc_id" --
    # one code path, not a special-cased first run.
    bronze_current = spark.table(args.bronze_table).filter(F.col("valid_to").isNull())
    last_seen = spark.table(args.silver_table).select(
        "doc_id", F.col("ingestion_timestamp").alias("_last_ingestion_timestamp")
    )
    new_ids = (
        bronze_current.join(last_seen, "doc_id", "left")
        .filter(
            F.col("_last_ingestion_timestamp").isNull()
            | (F.col("ingestion_timestamp") > F.col("_last_ingestion_timestamp"))
        )
        .select("doc_id")
    )

    # Reconsideration: a file already marked SKIPPED_MAX_SIZE is outside
    # the watermark forever unless re-checked here -- this is what makes
    # raising max_file_size_mb in config actually un-skip files on the
    # next run, rather than requiring a full silver rebuild.
    previously_skipped_for_size = (
        spark.table(args.silver_table)
        .filter(F.col("parse_status") == "SKIPPED_MAX_SIZE")
        .select("doc_id")
    )
    reconsidered_ids = (
        spark.table(args.bronze_table)
        .filter(F.col("valid_to").isNull())
        .filter(F.col("file_size") <= F.lit(max_file_size_bytes))
        .join(previously_skipped_for_size, "doc_id", "left_semi")
        .select("doc_id")
    )

    candidate_ids = [
        row.doc_id for row in new_ids.unionByName(reconsidered_ids).distinct().collect()
    ]

    for i in range(0, len(candidate_ids), batch_size):
        chunk_ids = candidate_ids[i:i + batch_size]
        chunk_df = (
            spark.table(args.bronze_table)
            .filter(F.col("valid_to").isNull())
            .filter(F.col("doc_id").isin(chunk_ids))
        )
        _process_batch(
            chunk_df, args.bronze_table, args.silver_table, args.failures_table,
            resolve_method_udf, udf_parse_udf, args.source_volume_path, meta,
            max_file_size_bytes,
        )


if __name__ == "__main__":
    main()
