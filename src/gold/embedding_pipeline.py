"""
gold_document_chunks -> gold_embeddings, one row per chunk_id. Reads
ONLY gold_document_chunks + silver_documents -- never bronze, never a
parsing engine. Kept as its own table rather than columns bolted onto
gold_document_chunks specifically so a future embedding-model migration
re-embeds existing chunk_text without re-storing or reprocessing it
(blue-green, not dual-write -- see docs/DESIGN.md).

Candidate selection follows the exact same pipeline_watermarks pattern
as document_extracts_pipeline.py and chunking_pipeline.py (stage =
STAGE_NAME, compared against silver_documents.parsed_at, per doc_id,
never a global MAX) -- this stage is just as sparse as those two (a
doc_id with no success, or deleted, produces zero chunks and therefore
zero embeddings), so it needs the same tracking table for the same
reason: nowhere else to record "checked this doc_id, correctly found
nothing to embed."

embedding_model is read from parsing.yml... no -- from its own
dedicated config (src/gold/config/embedding.yml), not a bundle variable
baked into the job at deploy time, so a model change doesn't require a
redeploy, only a rerun. ai_query('<model>', chunk_text) is a SQL
function (same category as ai_parse_document/ai_extract) -- applied at
the DataFrame level via F.expr, not from inside a Python UDF.

Processing per doc_id, every time it's selected as a candidate: delete
its existing rows from gold_embeddings unconditionally, then re-embed
from CURRENT gold_document_chunks rows -- full delete-then-insert, not
a MERGE, for the same reason every other stage uses one: chunk_id
membership for a doc_id isn't stable across a re-chunk (location_label/
part_index can shift), so a keyed merge would orphan rows.
"""
import sys

if "--src-root" in sys.argv:
    _src_root = sys.argv[sys.argv.index("--src-root") + 1]
    if _src_root not in sys.path:
        sys.path.insert(0, _src_root)

import argparse

import yaml
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

STAGE_NAME = "gold_embeddings"


def _process_doc_batch(spark, doc_ids, silver_table, gold_table, embeddings_table, watermark_table, embedding_model):
    if not doc_ids:
        return

    DeltaTable.forName(spark, embeddings_table).delete(F.col("doc_id").isin(doc_ids))

    chunks = spark.table(gold_table).filter(F.col("doc_id").isin(doc_ids))
    if not chunks.isEmpty():
        embedded = (
            chunks.withColumn(
                "embedding_vector",
                F.expr(f"CAST(ai_query('{embedding_model}', chunk_text) AS ARRAY<FLOAT>)"),
            )
            .withColumn("embedding_model", F.lit(embedding_model))
            .withColumn("embedded_at", F.current_timestamp())
            .select(
                "chunk_id", "doc_id", "source_path", "file_name", "file_type", "directory_scope",
                "meta_department", "meta_region", "meta_product", "content_hash", "location_label",
                "title", "section_header", "chunk_text", "embedding_model", "embedding_vector", "embedded_at",
            )
        )
        if not embedded.isEmpty():
            embedded.write.format("delta").mode("append").saveAsTable(embeddings_table)

    batch_docs = spark.table(silver_table).filter(F.col("doc_id").isin(doc_ids))
    watermark_updates = (
        batch_docs.select("doc_id", F.col("parsed_at").alias("source_timestamp"))
        .withColumn("stage", F.lit(STAGE_NAME))
        .withColumn("checked_at", F.current_timestamp())
    )
    (
        DeltaTable.forName(spark, watermark_table).alias("t")
        .merge(watermark_updates.alias("s"), "t.stage = s.stage AND t.doc_id = s.doc_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--src-root", required=True)
    parser.add_argument("--silver-table", required=True)
    parser.add_argument("--gold-table", required=True)
    parser.add_argument("--embeddings-table", required=True)
    parser.add_argument("--watermark-table", required=True)
    parser.add_argument("--embedding-config-path", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    with open(args.embedding_config_path) as f:
        config = yaml.safe_load(f) or {}
    embedding_model = config.get("embedding_model", "databricks-gte-large-en")
    batch_size = config.get("batch_size", 200)

    tracked = (
        spark.table(args.watermark_table)
        .filter(F.col("stage") == STAGE_NAME)
        .select("doc_id", F.col("source_timestamp").alias("_last_checked"))
    )
    candidate_ids = [
        row.doc_id for row in
        spark.table(args.silver_table)
        .join(tracked, "doc_id", "left")
        .filter(
            F.col("_last_checked").isNull()
            | (F.col("parsed_at") > F.col("_last_checked"))
        )
        .select("doc_id")
        .collect()
    ]

    for i in range(0, len(candidate_ids), batch_size):
        chunk_ids = candidate_ids[i:i + batch_size]
        _process_doc_batch(
            spark, chunk_ids, args.silver_table, args.gold_table,
            args.embeddings_table, args.watermark_table, embedding_model,
        )


if __name__ == "__main__":
    main()
