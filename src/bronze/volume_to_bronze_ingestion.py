"""
Bronze ingestion: volume -> bronze_documents.

Auto Loader (efficient incremental file discovery, checkpoint-tracked)
feeds a foreachBatch sink that applies SCD2 directly against a plain
Delta table -- not a Lakeflow-managed one, so none of the structural
restrictions hit earlier apply here (self-reference, streaming-source-
must-be-append-only, apply_changes-needs-a-streaming-source): we have
full control over the merge logic ourselves, via utils/scd2.py.

Run as a Databricks Job task (spark_python_task), not a notebook -- see
project history: clean imports for utils, pytest-testable outside the
cluster, no %run fragility.

Captures every file, every type, unconditionally, except types a team
has deliberately excluded via config/ingestion_scope.yml. File type is
identified from the path extension via a simple anchored regex -- never
by opening/parsing the file -- deliberate given this is a governed
volume where only legitimate files are expected to land.

Deletion handling: Auto Loader never emits an event for a file that
disappears -- a separate job (reconcile_deletions.py) detects that and
writes to bronze_deletion_audit. This script reads that audit trail as
its own stream, reshapes each record into a tombstone row (no content,
is_deleted = true), and merges it through the exact same apply_scd2 path
as a real capture -- a deletion is just another version event.
"""
import argparse

import yaml
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from utils.scd2 import apply_scd2
from utils.deletion import build_deletion_tombstones

BRONZE_COLUMNS = [
    "doc_id", "content", "source_path", "file_name", "file_size", "file_modification_time",
    "ingestion_timestamp", "content_hash", "file_type", "in_scope", "is_deleted",
]

# Identification only, never validation -- a type not listed here is
# captured as "unknown", not dropped (unless excluded by an allow-list
# in config/ingestion_scope.yml). Matching is anchored (`$`) so "xls"
# and "xlsx" can never collide.
KNOWN_FILE_TYPES = {
    "pdf": "pdf", "txt": "text", "docx": "docx", "pptx": "pptx", "xlsx": "xlsx", "xls": "xls",
}


def _file_type_expr(path_col):
    expr = F.lit("unknown")
    for extension, file_type in KNOWN_FILE_TYPES.items():
        expr = F.when(F.lower(path_col).rlike(rf"\.{extension}$"), F.lit(file_type)).otherwise(expr)
    return expr


def _load_allowed_file_types(config_path):
    with open(config_path) as f:
        config = yaml.safe_load(f) or {}
    return (config.get("ingestion_scope") or {}).get("allowed_file_types")


def _process_captures_batch(batch_df, _batch_id, target_table, allowed_file_types):
    with_type = batch_df.withColumn("file_type", _file_type_expr(F.col("path")))

    if allowed_file_types:
        in_scope_expr = (F.col("file_type") != "unknown") & F.col("file_type").isin(allowed_file_types)
    else:
        in_scope_expr = F.col("file_type") != "unknown"
    with_scope = with_type.withColumn("in_scope", in_scope_expr)
    scoped = with_scope.filter(F.col("in_scope")) if allowed_file_types else with_scope

    if scoped.isEmpty():
        return

    reshaped = scoped.select(
        F.sha2(F.col("path"), 256).alias("doc_id"),
        F.col("content"),
        F.col("path").alias("source_path"),
        F.element_at(F.split(F.col("path"), "/"), -1).alias("file_name"),
        F.col("length").alias("file_size"),
        F.col("modificationTime").alias("file_modification_time"),
        F.current_timestamp().alias("ingestion_timestamp"),
        F.sha2(F.col("content"), 256).alias("content_hash"),
        F.col("file_type"),
        F.col("in_scope"),
        F.lit(False).alias("is_deleted"),
    ).select(BRONZE_COLUMNS)

    apply_scd2(target_table, reshaped, key_col="doc_id", sequence_col="file_modification_time")


def _process_deletions_batch(batch_df, _batch_id, target_table):
    if batch_df.isEmpty():
        return
    tombstones = build_deletion_tombstones(batch_df).select(BRONZE_COLUMNS)
    apply_scd2(target_table, tombstones, key_col="doc_id", sequence_col="file_modification_time")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source-volume-path", required=True)
    parser.add_argument("--bronze-table", required=True)
    parser.add_argument("--deletion-audit-table", required=True)
    parser.add_argument("--ingestion-scope-config-path", required=True)
    parser.add_argument("--checkpoint-root", required=True)
    # Conservative defaults, not measured against this workload's real
    # file-size distribution -- binaryFile loads full file content per
    # row, so an unbounded batch at scale (e.g. 28K+ files) is a real
    # memory-pressure risk, not a hypothetical one. Tune after watching
    # a real run's memory/time profile. The deletion-audit stream below
    # doesn't need this: those rows are tiny (a path and a timestamp),
    # not file content.
    parser.add_argument("--max-files-per-trigger", type=int, default=500)
    parser.add_argument("--max-bytes-per-trigger", default="2g")
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    allowed_file_types = _load_allowed_file_types(args.ingestion_scope_config_path)

    captures_stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "binaryFile")
        .option("cloudFiles.useNotifications", "false")
        .option("cloudFiles.allowOverwrites", "true")
        .option("cloudFiles.schemaLocation", f"{args.checkpoint_root}/captures_schema")
        .option("cloudFiles.maxFilesPerTrigger", args.max_files_per_trigger)
        .option("cloudFiles.maxBytesPerTrigger", args.max_bytes_per_trigger)
        .load(args.source_volume_path)
    )
    (
        captures_stream.writeStream
        .foreachBatch(lambda df, bid: _process_captures_batch(df, bid, args.bronze_table, allowed_file_types))
        .option("checkpointLocation", f"{args.checkpoint_root}/captures_checkpoint")
        .trigger(availableNow=True)
        .start()
        .awaitTermination()
    )

    deletions_stream = spark.readStream.table(args.deletion_audit_table)
    (
        deletions_stream.writeStream
        .foreachBatch(lambda df, bid: _process_deletions_batch(df, bid, args.bronze_table))
        .option("checkpointLocation", f"{args.checkpoint_root}/deletions_checkpoint")
        .trigger(availableNow=True)
        .start()
        .awaitTermination()
    )


if __name__ == "__main__":
    main()
