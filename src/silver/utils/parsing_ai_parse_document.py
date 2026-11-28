"""
Parsing via Databricks' native ai_parse_document AI Function -- the
primary engine for pdf/docx/pptx (alongside Azure Document Intelligence
as the team-configurable alternative; see parsing_pipeline.py).

Unlike every other parsing method in this package, this is NOT a
Python-callable library -- ai_parse_document is a SQL function that runs
on Databricks' own model-serving infrastructure. It cannot be called
from inside a Python UDF (there's no library to import; the call has to
be a DataFrame-level SQL expression), which is why this module operates
on a whole DataFrame rather than one row's bytes at a time, unlike every
sibling module here.

raw_parsed_data carries ai_parse_document's full VARIANT response
through to silver_documents untouched -- source of truth for the engine's
actual output, so full_text/sections can be re-derived later (e.g. once
figure-element handling is redesigned) without re-running the parser.
silver_document_extracts (see utils/document_extracts.py) is exactly
that re-derivation, done properly at element grain, downstream of this.

Output schema verified empirically against this project's real
workspace (not assumed from documentation) -- confirmed:
  - success: {"document": {"elements": [{"id", "type", "content",
    "confidence", "bbox", ...}], "pages": [...]}, "error_status": null,
    "metadata": {"version": "2.0", ...}}
  - failure: {"document": {"elements": [], "pages": [...]},
    "error_status": [{"error_message", "page_id"}], "metadata": {...}}
  - confirmed REJECTED outright (not attempted here): plain text
    ("Unsupported file format: unknown") and xlsx ("Unsupported file
    format: xlsx") -- both are routed to custom_parsing instead.
  - confirmed speaker notes on pptx are NOT captured at all (verified
    against a test file with a populated notes_slide) -- this is a
    vision/layout model over rendered slides, not an OOXML-part reader.
    A separate python-pptx-based notes extractor is the agreed design
    for that, run alongside whichever engine handles the slide body --
    not yet implemented.

NOT verified: documents with tables or multi-column layouts. The
chart/figure-element investigation (docs/DESIGN.md) found real
variability in what `content` looks like for type="figure" -- JSON,
empty, plain text, or a low-confidence "..." placeholder -- not reflected
in the parsing below, which still treats every element's `content`
uniformly for full_text/sections. That per-shape handling now lives in
utils/document_extracts.py instead, operating on raw_parsed_data at
element grain -- deliberately NOT duplicated here.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

_ELEMENTS_TYPE = "ARRAY<STRUCT<id:INT,type:STRING,content:STRING,confidence:DOUBLE>>"
_ERROR_STATUS_TYPE = "ARRAY<STRUCT<error_message:STRING,page_id:INT>>"


def apply_ai_parse_document(df: DataFrame) -> DataFrame:
    """Expects a `content` column; adds parsing_method_used, parse_status,
    full_text, sections, error_message, raw_parsed_data. Leaves all of
    df's other columns untouched."""
    parsed = (
        df.withColumn("raw_parsed_data", F.expr("ai_parse_document(content)"))
        .withColumn("_elements", F.expr(f"TRY_CAST(raw_parsed_data:document:elements AS {_ELEMENTS_TYPE})"))
        .withColumn("_errors", F.expr(f"TRY_CAST(raw_parsed_data:error_status AS {_ERROR_STATUS_TYPE})"))
    )

    parsed = (
        parsed.withColumn(
            "sections",
            F.expr(
                "transform(_elements, x -> named_struct("
                "'heading', CAST(NULL AS STRING), 'text', x.content, 'position', x.id))"
            ),
        )
        .withColumn("full_text", F.expr("array_join(transform(_elements, x -> x.content), '\\n\\n')"))
        .withColumn("error_message", F.expr("array_join(transform(_errors, x -> x.error_message), '; ')"))
        .withColumn("parsing_method_used", F.lit("ai_parse_document"))
    )

    parsed = parsed.withColumn(
        "parse_status",
        F.when(F.size(F.coalesce(F.col("_errors"), F.array())) > 0, F.lit("corrupt"))
        .when(F.col("full_text").isNull() | (F.length(F.col("full_text")) == 0), F.lit("empty"))
        .otherwise(F.lit("success")),
    )

    return parsed.drop("_elements", "_errors")
