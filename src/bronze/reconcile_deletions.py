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

bronze_oversized_files is the one exception to that rule: a row there
never carried content in the first place (there was nothing to
tombstone), so a file detected deleted while oversized is closed out
directly, here, via close_resolved_rows -- no audit-table round trip,
no ingest.py involvement, since there's no tombstone row with content
to preserve the way a real bronze_documents deletion needs one.

A plain batch script, not a streaming job -- this is a one-shot
list-diff-write operation with no incremental state of its own, run as
a Databricks Job task on its own schedule.
"""
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from utils.deletion import detect_deleted_paths
from utils.scd2 import close_resolved_rows


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source-volume-path", required=True)
    parser.add_argument("--bronze-table", required=True)
    parser.add_argument("--oversized-table", required=True)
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
        .filter("valid_to IS NULL AND is_deleted = false")
        .select("source_path")
    )

    deleted = detect_deleted_paths(current_paths, active_bronze_paths)

    deleted_count = deleted.count()
    if deleted_count == 0:
        print("Reconciliation: no bronze_documents deletions detected.")
    else:
        audit_records = deleted.withColumn("detected_deleted_at", F.current_timestamp())
        audit_records.write.format("delta").mode("append").saveAsTable(args.deletion_audit_table)
        print(f"Reconciliation: wrote {deleted_count} deletion audit record(s) to {args.deletion_audit_table}.")

    # Same check against bronze_oversized_files' own currently-open rows
    # -- a file that was too large to capture and then got deleted
    # entirely (not rectified, just removed) would otherwise sit there
    # forever claiming to be currently oversized.
    active_oversized_paths = (
        spark.table(args.oversized_table)
        .filter("valid_to IS NULL")
        .select("source_path")
    )
    deleted_oversized = detect_deleted_paths(current_paths, active_oversized_paths)
    deleted_oversized_count = deleted_oversized.count()
    if deleted_oversized_count == 0:
        print("Reconciliation: no bronze_oversized_files deletions detected.")
    else:
        resolved = deleted_oversized.withColumn("file_modification_time", F.current_timestamp())
        close_resolved_rows(
            args.oversized_table, resolved, key_col="source_path", sequence_col="file_modification_time",
        )
        print(f"Reconciliation: closed {deleted_oversized_count} bronze_oversized_files row(s) for deleted files.")


if __name__ == "__main__":
    main()
