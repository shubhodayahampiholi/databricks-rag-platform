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
chart-heavy pptx files (docs/DESIGN.md, Silver Layer):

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

element_role buckets element_type into two groups, confirmed against
how production chunkers (Unstructured.io's chunk_by_title; a production
"attach_headings" pattern) handle the same problem -- NOT invented here:

- "page_context": `title`/`section_header` (sticky headers -- see
  below) and `page_footer`/`page_header`/`page_number` (running
  marginalia -- confirmed live at real volume: page_number alone is
  117 of our ~440 sampled elements, more common than body text on many
  slides; embedding this as body content would be pure noise and a
  false-keyword-match risk, not signal).
- "body": everything else -- what a chunking step should actually
  chunk.

Sticky headers (title, section_header) additionally get carried forward
across slides/groups that have none of their own -- see
_carry_forward_headers. This is the standard production pattern
(Unstructured.io's chunk_by_title closes a chunk only at the NEXT title,
not at every slide boundary; a production "attach_headings" step
carries the latest heading across pages lacking one) -- confirmed over
a reset-per-slide alternative, which would have lost context for the
common case of an untitled slide being a continuation of the preceding
titled one. Deliberately NOT a new column: a slide missing its own
title/section_header gets an additional ROW instead, carrying the
nearest preceding one's text forward. `element_id IS NULL` is the
signal that a row is synthesized this way rather than reported by
ai_parse_document -- every genuine element has a real id; nothing this
module fabricates does. This keeps gold's job exactly as simple as
intended: read one group_key, its title/section_header row (if any
title has appeared anywhere earlier in the doc) is already sitting
there, real or carried -- no cross-slide lookup required downstream.

group_key is the natural chunking/grouping unit for whichever engine
produced the row -- ai_parse_document's own page_id (as a string) for
pdf/docx/pptx, the sheet name for custom_parsing's xlsx/xls output, NULL
for plain text. Deliberately generic across engines rather than scoped
to one file type, so a downstream chunking step has one consistent
column to group by regardless of which engine produced a document's
rows. NOTE: verified against pptx only so far -- pdf/docx page grouping
via ai_parse_document's bbox[].page_id, and whether sticky-header
carry-forward should behave the same way for continuous-flow PDF/DOCX
sections, is UNVERIFIED against a real multi-page/multi-element document
of either type; revisit once real samples exist (see docs/DESIGN.md).
"""
import json

from pyspark.sql import DataFrame, Window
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

# Pre-classification shape -- what _carry_forward_headers produces and
# what the raw posexplode of ai_parse_document's elements looks like,
# before element_role/content_shape/semantic_text/extract_id are added.
_BASE_SCHEMA = StructType([
    StructField("doc_id", StringType()),
    StructField("content_hash", StringType()),
    StructField("parsing_method_used", StringType()),
    StructField("group_key", StringType()),
    StructField("element_id", IntegerType()),
    StructField("position", IntegerType()),
    StructField("element_type", StringType()),
    StructField("raw_content", StringType()),
    StructField("description", StringType()),
    StructField("confidence", DoubleType()),
])

_STICKY_HEADER_TYPES = ["title", "section_header"]
# "signature" confirmed live against real pdf offer letters -- a
# signature block/line, not substantive content to embed. "footnote"
# (also confirmed live) is deliberately NOT here -- treated as body,
# since footnotes are usually real content (a clarification, a caveat)
# just rendered smaller, not marginalia.
_MARGINALIA_TYPES = ["page_footer", "page_header", "page_number", "signature"]
_PAGE_CONTEXT_TYPES = _STICKY_HEADER_TYPES + _MARGINALIA_TYPES

# Wider than parsing_ai_parse_document.py's own cast -- that module only
# needs id/type/content/confidence for full_text/sections; this one also
# needs description (ignored there) and bbox (for group_key).
_ELEMENTS_TYPE = (
    "ARRAY<STRUCT<id:INT,type:STRING,content:STRING,description:STRING,"
    "confidence:DOUBLE,bbox:ARRAY<STRUCT<coord:ARRAY<INT>,page_id:INT>>>>"
)


def _empty_extracts_df(spark):
    return spark.createDataFrame([], EXTRACTS_SCHEMA)


def _empty_base_df(spark):
    return spark.createDataFrame([], _BASE_SCHEMA)


def _carry_forward_headers(base: DataFrame, header_types: list) -> DataFrame:
    """For every (doc_id, group_key) that has at least one element but no
    element of a given header_type, synthesize one more row for that
    group by copying the nearest PRECEDING element of that same
    header_type (by position, within the same doc_id) forward. Each
    header_type (title, section_header) is resolved independently -- a
    slide can have its own section_header while still inheriting its
    title, or vice versa.

    Returns rows in _BASE_SCHEMA shape (not yet classified) so the
    caller can union them with the real elements and run
    element_role/content_shape/semantic_text once, uniformly, over both."""
    groups = base.groupBy("doc_id", "group_key").agg(F.min("position").alias("_group_start"))

    results = []
    for header_type in header_types:
        headers = base.filter(F.col("element_type") == header_type).select(
            "doc_id", "group_key", "position", "raw_content", "description",
            "content_hash", "parsing_method_used",
        )
        if headers.isEmpty():
            continue

        groups_without = groups.join(
            headers.select("doc_id", "group_key").distinct(), ["doc_id", "group_key"], "left_anti"
        )
        if groups_without.isEmpty():
            continue

        candidates = (
            groups_without.join(
                headers.select(
                    "doc_id", "position", "raw_content", "description",
                    "content_hash", "parsing_method_used",
                ),
                "doc_id",
            )
            .filter(F.col("position") < F.col("_group_start"))
        )
        if candidates.isEmpty():
            continue

        window = Window.partitionBy("doc_id", "group_key").orderBy(F.col("position").desc())
        nearest = candidates.withColumn("_rn", F.row_number().over(window)).filter(F.col("_rn") == 1)

        results.append(
            nearest.select(
                "doc_id", "content_hash", "parsing_method_used", "group_key",
                F.lit(None).cast("int").alias("element_id"),
                F.lit(-1).alias("position"),
                F.lit(header_type).alias("element_type"),
                "raw_content", "description",
                F.lit(None).cast("double").alias("confidence"),
            )
        )

    if not results:
        return _empty_base_df(base.sparkSession)

    out = results[0]
    for r in results[1:]:
        out = out.unionByName(r)
    return out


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


def _apply_element_role(df: DataFrame) -> DataFrame:
    return df.withColumn(
        "element_role",
        F.when(F.col("element_type").isin(_PAGE_CONTEXT_TYPES), F.lit("page_context")).otherwise(F.lit("body")),
    )


def _apply_extract_id(df: DataFrame) -> DataFrame:
    # Real elements: doc_id + their own (unique, per-parse) element_id.
    # Synthesized carry-forward rows have no element_id (that's the
    # point) -- doc_id + header type + group_key is unique instead,
    # since _carry_forward_headers produces at most one row per
    # (doc_id, group_key, header_type).
    return df.withColumn(
        "extract_id",
        F.when(
            F.col("element_id").isNotNull(),
            F.concat_ws("_", F.col("doc_id"), F.col("element_id").cast("string")),
        ).otherwise(
            F.concat_ws("_", F.col("doc_id"), F.lit("carried"), F.col("element_type"), F.col("group_key"))
        ),
    )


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
    shredding (posexplode), not a Python loop over the parsed JSON --
    plus one additional synthesized row per slide/group missing a
    sticky header (title/section_header) of its own, see
    _carry_forward_headers."""
    if df.isEmpty():
        return _empty_extracts_df(df.sparkSession)

    exploded = (
        df.withColumn("_elements", F.expr(f"TRY_CAST(raw_parsed_data:document:elements AS {_ELEMENTS_TYPE})"))
        .select(
            "doc_id", "content_hash", "parsing_method_used",
            F.posexplode("_elements").alias("_position", "_el"),
        )
    )

    base = exploded.select(
        "doc_id", "content_hash", "parsing_method_used",
        F.expr("CAST(try_element_at(_el.bbox, 1).page_id AS STRING)").alias("group_key"),
        F.col("_el.id").alias("element_id"),
        F.col("_position").cast("int").alias("position"),
        F.col("_el.type").alias("element_type"),
        F.col("_el.content").alias("raw_content"),
        F.col("_el.description").alias("description"),
        F.col("_el.confidence").alias("confidence"),
    )

    carried = _carry_forward_headers(base, _STICKY_HEADER_TYPES)
    all_elements = base.unionByName(carried)

    shredded = _apply_element_role(all_elements)
    shredded = _apply_extract_id(shredded)
    shredded = _apply_content_shape(shredded)
    shredded = _apply_semantic_text(shredded)
    return shredded.withColumn("extracted_at", F.current_timestamp()).select(EXTRACTS_COLUMNS)


def shred_sections(df: DataFrame) -> DataFrame:
    """df: silver_documents rows where parsing_method_used is
    custom_parsing or azure_document_intelligence and parse_status ==
    "success" (caller's responsibility to filter). One output row per
    `sections` entry -- already structured by the engine itself
    (heading/text/position), so there's no shape ambiguity to classify
    and no sticky-header concept at all (neither engine ever produces a
    title/section_header-typed element): content_shape is always
    "text", element_role is always "body", and semantic_text is the
    text as-is."""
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
