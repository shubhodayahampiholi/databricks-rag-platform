"""
Generic SCD Type 2 upsert against a Delta table, via the standard
"merge_key" technique: each incoming row is staged up to twice in a
single MERGE --

  - a copy carrying the real key, generated ONLY when a strictly older
    current row genuinely exists for that key (an explicit join checks
    this beforehand, rather than hoping the MERGE's own ON clause sorts
    it out) -- this copy matches that row and closes it out.
  - a copy carrying a merge_key that can never match anything in the
    target (always generated, one per incoming key) -- this always
    falls into the insert branch, becoming the new current row.

One atomic MERGE performs both the close-out and the insert together.
Not Lakeflow's apply_changes: this is a plain Delta table, written to
directly, with no streaming-source or self-reference restrictions.

"Current" is tracked by valid_to IS NULL alone -- no separate
is_current boolean. The two would always move in lockstep (every place
one gets set, so does the other), which is exactly the sign that one of
them is redundant rather than a safety net.
"""
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def apply_scd2(target_table: str, changes_df: DataFrame, key_col: str, sequence_col: str) -> None:
    spark = changes_df.sparkSession

    # Within this batch, keep only the latest event per key -- two
    # events for the same key in one batch must not both independently
    # try to become "the new current row".
    window = Window.partitionBy(key_col).orderBy(F.col(sequence_col).desc())
    deduped = (
        changes_df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    existing_current = (
        spark.table(target_table)
        .filter("valid_to IS NULL")
        .select(
            F.col(key_col).alias("_existing_key"),
            F.col(sequence_col).alias("_existing_sequence"),
        )
    )

    staged_close = (
        deduped.join(existing_current, deduped[key_col] == existing_current["_existing_key"], "inner")
        .filter(F.col(sequence_col) > F.col("_existing_sequence"))
        .withColumn("_merge_key", F.col(key_col))
        .drop("_existing_key", "_existing_sequence")
    )
    staged_insert = deduped.withColumn("_merge_key", F.lit(None).cast("string"))
    staged = staged_close.unionByName(staged_insert)

    target = DeltaTable.forName(spark, target_table)
    (
        target.alias("t")
        .merge(staged.alias("s"), f"t.{key_col} = s._merge_key AND t.valid_to IS NULL")
        .whenMatchedUpdate(set={"valid_to": f"s.{sequence_col}"})
        .whenNotMatchedInsert(
            values={
                **{c: f"s.{c}" for c in changes_df.columns},
                "valid_from": f"s.{sequence_col}",
                "valid_to": "CAST(NULL AS TIMESTAMP)",
            }
        )
        .execute()
    )


def close_resolved_rows(target_table: str, resolved_df: DataFrame, key_col: str, sequence_col: str) -> None:
    """Closes target_table's open row (valid_to IS NULL) for every key in
    resolved_df, with NO insert branch -- unlike apply_scd2, this never
    writes a new current row, because resolved_df's own data already
    went somewhere else this run (a different table entirely, not a new
    version of this one). Exists for exactly one situation: a doc_id
    just got captured on one side of a size-based (or similar) split
    and this table is the OTHER side, so whatever open row it was
    holding for that doc_id is now stale and should retire quietly, not
    be superseded by a row that doesn't belong in this table's schema.
    valid_to uses resolved_df's own sequence_col value, same convention
    apply_scd2 uses when closing a row, so a resolved row's valid_to
    lines up with the real event that resolved it, not whenever this
    job happened to run."""
    spark = resolved_df.sparkSession
    deduped = resolved_df.select(key_col, sequence_col).dropDuplicates([key_col])
    target = DeltaTable.forName(spark, target_table)
    (
        target.alias("t")
        .merge(deduped.alias("s"), f"t.{key_col} = s.{key_col} AND t.valid_to IS NULL")
        .whenMatchedUpdate(set={"valid_to": f"s.{sequence_col}"})
        .execute()
    )
