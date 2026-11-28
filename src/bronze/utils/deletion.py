"""
Deletion-related logic shared between ingest.py (turning an audit record
into a real bronze row) and reconcile_deletions.py (detecting a deletion
in the first place). Kept together since both are "deletion logic", per
project convention -- reusable pieces live in utils, not inlined in the
scripts that orchestrate them.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_deletion_tombstones(audit_df: DataFrame) -> DataFrame:
    """Reshapes bronze_deletion_audit rows (source_path,
    detected_deleted_at) into tombstone rows matching bronze_documents'
    schema -- a deletion is just another version event with no content,
    fed through the same apply_scd2 call as a real capture, not a
    special case needing its own merge logic."""
    return audit_df.select(
        F.sha2(F.col("source_path"), 256).alias("doc_id"),
        F.lit(None).cast("binary").alias("content"),
        F.col("source_path"),
        F.element_at(F.split(F.col("source_path"), "/"), -1).alias("file_name"),
        F.lit(None).cast("long").alias("file_size"),
        F.col("detected_deleted_at").alias("file_modification_time"),
        F.current_timestamp().alias("ingestion_timestamp"),
        F.lit(None).cast("string").alias("content_hash"),
        F.lit(None).cast("string").alias("file_type"),
        F.lit(None).cast("boolean").alias("in_scope"),
        F.lit(True).alias("is_deleted"),
    )


def detect_deleted_paths(current_paths_df: DataFrame, active_bronze_paths_df: DataFrame) -> DataFrame:
    """Paths bronze currently considers active (is_current = true,
    is_deleted = false) but which are no longer present in a fresh
    listing of the volume -- both DataFrames must have a single
    `source_path` column. Already-tombstoned paths are excluded from
    active_bronze_paths_df by the caller, so a path doesn't get
    re-flagged as deleted on every subsequent run."""
    return active_bronze_paths_df.join(current_paths_df, "source_path", "left_anti")
