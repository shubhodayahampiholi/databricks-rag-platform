"""
Shredding silver_documents' parsed output into silver_document_extracts
-- one row per element, not per document. Pure reshaping of already-
parsed data (raw_parsed_data for ai_parse_document rows, sections for
the two UDF-based engines) -- never touches bronze, never calls a
parsing engine. This is deliberately a separate concern from
parsing_pipeline.py: because raw_parsed_data is preserved verbatim, this
logic can be rewritten and rerun anytime the interpretation rules below
improve, without re-paying for ai_parse_document.

content_shape / semantic_text rules -- a per-element judgment call, not
a cross-element (chunking/assembly) one. Confirmed live against 8 real
chart-heavy pptx files (docs/DESIGN.md, Silver Layer, Open problem:
chart/figure extraction quality):

- Any element type other than "figure": always content_shape "text",
  semantic_text is just raw_content verbatim. No shape ambiguity was
  ever observed outside figure elements.
- "figure", content NULL/empty: "empty", semantic_text = description.
- "figure", content literally "...": "placeholder_ellipsis" -- a
  distinct low-confidence failure shape from both empty and real
  content; semantic_text = description.
- "figure", content starting with "{": "structured_json" --
  description plus a flattened rendering of the parsed chart values
  (see _flatten_structured_json), since the raw JSON string itself is
  not useful for embedding/keyword search as-is.
- "figure", anything else: "plain_text" -- description and raw_content
  combined; both are already short, real text, no parsing needed.

group_key is the natural chunking/grouping unit for whichever engine
produced the row -- ai_parse_document's own page_id (as a string) for
pdf/docx/pptx, the sheet name for custom_parsing's xlsx/xls output, NULL
for plain text. Deliberately generic across engines rather than scoped
to one file type, so a downstream chunking step has one consistent
column to group by regardless of which engine produced a document's
rows. NOTE: verified against pptx only so far -- pdf/docx page grouping
via ai_parse_document's bbox[].page_id is UNVERIFIED against a real
multi-page/multi-element document of either type; revisit once real
samples exist (see docs/DESIGN.md).

element_role distinguishes body content from page-level context
(page_footer today; speaker notes will be "page_context" too, once that
extractor exists) -- NOT dropped, NOT concatenated into body text as
prose. Assembling body + context into an actual retrieval chunk is
gold's job, reading this table -- not done here.
"""
import json

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, TimestampType,
)

EXTRACTS_COLUMNS = [
    "extract_id", "doc_id", "content_hash", "parsing_method_used", "group_key",
    "element_id", "position", "element_type", "element_role",
    "raw_content", "description", "confidence", "content_shape", "semantic_text", "extracted_at",
]

EXTRACTS_SCHEMA = StructType([
    StructField("extract_id", StringType()),
    StructField("doc_id", StringType()),
    StructField("content_hash", StringType()),
    StructField("parsing_method_used", StringType()),
    StructField("group_key", StringType()),
    StructField("element_id", IntegerType()),
    StructField("position", IntegerType()),
    StructField("element_type", StringType()),
    StructField("element_role", StringType()),
    StructField("raw_content", StringType()),
    StructField("description", StringType()),
    StructField("confidence", DoubleType()),
    StructField("content_shape", StringType()),
    StructField("semantic_text", StringType()),
    StructField("extracted_at", TimestampType()),
])

# Wider than parsing_ai_parse_document.py's own cast -- that module only
# needs id/type/content/confidence for full_text/sections; this one also
# needs description (ignored there) and bbox (for group_key).
_ELEMENTS_TYPE = (
    "ARRAY<STRUCT<id:INT,type:STRING,content:STRING,description:STRING,"
    "confidence:DOUBLE,bbox:ARRAY<STRUCT<coord:ARRAY<INT>,page_id:INT>>>>"
)


def _empty_extracts_df(spark):
    return spark.createDataFrame([], EXTRACTS_SCHEMA)


def _flatten_structured_json(content):
    """Turns a figure's {"title": ..., "values": {series: {category:
    value}}} content string into a short, keyword-searchable sentence.
    Defensive: falls back to the raw string if it doesn't parse the way
    every sample so far has -- this is a narrow, deterministic data
    transform, not a parsing engine call, same category of Python use
    as custom_parsing's spreadsheet reads."""
    if not content:
        return None
    try:
        data = json.loads(content)
    except (ValueError, TypeError):
        return content
    if not isinstance(data, dict):
        return content

    title = data.get("title")
    # ai_parse_document has been observed stringifying an absent title as
    # the literal text "None" (not JSON null) -- confirmed live across
    # every one of the 8 chart-file samples. Treat it as absent, not as
    # a real title, or every chart's semantic_text gets a spurious
    # ". None." fragment.
    if title == "None":
        title = None
    values = data.get("values")
    parts = []
    if isinstance(values, dict):
        multi_series = len(values) > 1
        for series_name, series_values in values.items():
            if not isinstance(series_values, dict):
                continue
            for category, value in series_values.items():
                label = f"{series_name} - {category}" if multi_series else category
                parts.append(f"{label}: {value}")

    flattened = ", ".join(parts)
    if title and flattened:
        return f"{title}. {flattened}"
    return title or flattened or content


_flatten_structured_json_udf = F.udf(_flatten_structured_json, StringType())


def _apply_content_shape(df: DataFrame) -> DataFrame:
    return df.withColumn(
        "content_shape",
        F.when(F.col("element_type") != "figure", F.lit("text"))
        .when(F.col("raw_content").isNull() | (F.length(F.col("raw_content")) == 0), F.lit("empty"))
        .when(F.trim(F.col("raw_content")) == "...", F.lit("placeholder_ellipsis"))
        .when(F.col("raw_content").startswith("{"), F.lit("structured_json"))
        .otherwise(F.lit("plain_text")),
    )


def _apply_semantic_text(df: DataFrame) -> DataFrame:
    return df.withColumn(
        "semantic_text",
        F.when(F.col("content_shape") == "text", F.col("raw_content"))
        .when(F.col("content_shape").isin("empty", "placeholder_ellipsis"), F.col("description"))
        .when(
            F.col("content_shape") == "structured_json",
            F.concat_ws(". ", F.coalesce(F.col("description"), F.lit("")), _flatten_structured_json_udf(F.col("raw_content"))),
        )
        .otherwise(  # plain_text
            F.concat_ws(": ", F.coalesce(F.col("description"), F.lit("")), F.col("raw_content"))
        ),
    )


def shred_ai_parse_document(df: DataFrame) -> DataFrame:
    """df: silver_documents rows where parsing_method_used ==
    "ai_parse_document" and parse_status == "success" (caller's
    responsibility to filter -- this assumes raw_parsed_data is
    populated). One output row per element via native VARIANT
    shredding (posexplode), not a Python loop over the parsed JSON."""
    if df.isEmpty():
        return _empty_extracts_df(df.sparkSession)

    exploded = (
        df.withColumn("_elements", F.expr(f"TRY_CAST(raw_parsed_data:document:elements AS {_ELEMENTS_TYPE})"))
        .select(
            "doc_id", "content_hash", "parsing_method_used",
            F.posexplode("_elements").alias("_position", "_el"),
        )
    )

    shredded = exploded.select(
        F.concat_ws("_", F.col("doc_id"), F.col("_el.id").cast("string")).alias("extract_id"),
        "doc_id", "content_hash", "parsing_method_used",
        F.expr("CAST(try_element_at(_el.bbox, 1).page_id AS STRING)").alias("group_key"),
        F.col("_el.id").alias("element_id"),
        F.col("_position").cast("int").alias("position"),
        F.col("_el.type").alias("element_type"),
        F.when(F.col("_el.type") == "page_footer", F.lit("page_context")).otherwise(F.lit("body")).alias("element_role"),
        F.col("_el.content").alias("raw_content"),
        F.col("_el.description").alias("description"),
        F.col("_el.confidence").alias("confidence"),
    )

    shredded = _apply_content_shape(shredded)
    shredded = _apply_semantic_text(shredded)
    return shredded.withColumn("extracted_at", F.current_timestamp()).select(EXTRACTS_COLUMNS)


def shred_sections(df: DataFrame) -> DataFrame:
    """df: silver_documents rows where parsing_method_used is
    custom_parsing or azure_document_intelligence and parse_status ==
    "success" (caller's responsibility to filter). One output row per
    `sections` entry -- already structured by the engine itself
    (heading/text/position), so there's no shape ambiguity to classify:
    content_shape is always "text" and semantic_text is the text as-is."""
    if df.isEmpty():
        return _empty_extracts_df(df.sparkSession)

    element_type_expr = F.when(
        F.col("parsing_method_used") == "custom_parsing", F.lit("row")
    ).otherwise(F.lit("page_text"))

    exploded = df.select(
        "doc_id", "content_hash", "parsing_method_used",
        element_type_expr.alias("element_type"),
        F.explode("sections").alias("_section"),
    )

    shredded = exploded.select(
        F.concat_ws("_", F.col("doc_id"), F.col("_section.position").cast("string")).alias("extract_id"),
        "doc_id", "content_hash", "parsing_method_used",
        F.col("_section.heading").alias("group_key"),
        F.col("_section.position").alias("element_id"),
        F.col("_section.position").alias("position"),
        "element_type",
        F.lit("body").alias("element_role"),
        F.col("_section.text").alias("raw_content"),
        F.lit(None).cast("string").alias("description"),
        F.lit(None).cast("double").alias("confidence"),
        F.lit("text").alias("content_shape"),
        F.col("_section.text").alias("semantic_text"),
    )
    return shredded.withColumn("extracted_at", F.current_timestamp()).select(EXTRACTS_COLUMNS)
