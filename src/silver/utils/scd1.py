"""
Generic SCD Type 1 upsert against a Delta table -- latest wins, no
history retained. Simpler than bronze's SCD2 (utils/scd2.py in bronze):
silver is deliberately "current state only" (bronze already keeps full
history), so a superseded row is just overwritten, never kept around.
"""
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def apply_scd1(target_table: str, changes_df: DataFrame, key_col: str, sequence_col: str) -> None:
    spark = changes_df.sparkSession

    # Within this batch, keep only the latest event per key.
    window = Window.partitionBy(key_col).orderBy(F.col(sequence_col).desc())
    deduped = (
        changes_df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    target = DeltaTable.forName(spark, target_table)
    (
        target.alias("t")
        .merge(deduped.alias("s"), f"t.{key_col} = s.{key_col}")
        .whenMatchedUpdateAll(condition=f"s.{sequence_col} >= t.{sequence_col}")
        .whenNotMatchedInsertAll()
        .execute()
    )
