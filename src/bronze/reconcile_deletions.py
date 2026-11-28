"""
Bronze deletion reconciliation: detects files that have disappeared from
the source volume -- Auto Loader can never see this, since deletion
produces no event at all -- and writes a record for each into
bronze_deletion_audit, the audit trail of every file this platform has
detected as removed.

Deliberately never writes to bronze_documents directly: that table's
merge logic (SCD2) is owned by ingest.py, via utils/scd2.py. This script
only detects and records; ingest.py is what actually turns an audit
record into a real, auditable row in bronze_documents itself.

A plain batch script, not a streaming job -- this is a one-shot
list-diff-write operation with no incremental state of its own, run as
a Databricks Job task on its own schedule.
"""
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from utils.deletion import detect_deleted_paths


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source-volume-path", required=True)
    parser.add_argument("--bronze-table", required=True)
    parser.add_argument("--deletion-audit-table", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()

    # Metadata-only listing -- selecting just path lets Spark's binaryFile
    # source skip reading file content. recursiveFileLookup is required:
    # unlike Auto Loader's cloudFiles (which always recurses), a plain
    # binaryFile read only lists the top level by default -- without
    # this option, every file in a subdirectory looks "deleted" to this
    # script (confirmed empirically: caused a real false-positive
    # deletion on a nested file before this fix).
    current_paths = (
        spark.read.format("binaryFile")
        .option("recursiveFileLookup", "true")
        .load(args.source_volume_path)
        .select(F.col("path").alias("source_path"))
    )

    # Already-tombstoned paths (is_deleted = true) are excluded so a
    # path already recorded as deleted doesn't get re-recorded on every
    # subsequent run.
    active_bronze_paths = (
        spark.table(args.bronze_table)
        .filter("is_current = true AND is_deleted = false")
        .select("source_path")
    )

    deleted = detect_deleted_paths(current_paths, active_bronze_paths)

    deleted_count = deleted.count()
    if deleted_count == 0:
        print("Reconciliation: no deletions detected.")
        return

    audit_records = deleted.withColumn("detected_deleted_at", F.current_timestamp())
    audit_records.write.format("delta").mode("append").saveAsTable(args.deletion_audit_table)
    print(f"Reconciliation: wrote {deleted_count} deletion audit record(s) to {args.deletion_audit_table}.")


if __name__ == "__main__":
    main()
