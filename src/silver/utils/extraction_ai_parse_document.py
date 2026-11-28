"""
Extraction via Databricks' native ai_parse_document AI Function -- the
primary engine for pdf/docx/pptx (alongside Azure Document Intelligence
as the team-configurable alternative; see extraction_pipeline.py).

Unlike every other extraction method in this package, this is NOT a
Python-callable library -- ai_parse_document is a SQL function that runs
on Databricks' own model-serving infrastructure. It cannot be called
from inside a Python UDF (there's no library to import; the call has to
be a DataFrame-level SQL expression), which is why this module operates
on a whole DataFrame rather than one row's bytes at a time, unlike every
sibling module here.

Output schema verified empirically against this project's real
workspace (not assumed from documentation) -- confirmed:
  - success: {"document": {"elements": [{"id", "type", "content",
    "confidence", "bbox", ...}], "pages": [...]}, "error_status": null,
    "metadata": {...}}
  - failure: {"document": {"elements": [], "pages": [...]},
    "error_status": [{"error_message", "page_id"}], "metadata": {...}}
  - confirmed REJECTED outright (not attempted here): plain text
    ("Unsupported file format: unknown") and xlsx ("Unsupported file
    format: xlsx") -- both are routed to custom_extraction instead.

NOT verified: documents with multiple element types (tables, images,
multi-column layouts) -- only tested against a single-page, single
text-element PDF. The parsing below assumes every element has a
meaningful `content` string; a richer document may have element types
that don't fit that assumption cleanly. Treat this as a solid first
version for the common case, not a complete mapping of every possible
ai_parse_document output shape.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

_ELEMENTS_TYPE = "ARRAY<STRUCT<id:INT,type:STRING,content:STRING,confidence:DOUBLE>>"
_ERROR_STATUS_TYPE = "ARRAY<STRUCT<error_message:STRING,page_id:INT>>"


def apply_ai_parse_document(df: DataFrame) -> DataFrame:
    """Expects a `content` column; adds extraction_method_used,
    extraction_status, full_text, sections, error_message. Leaves all
    of df's other columns untouched."""
    parsed = (
        df.withColumn("_parsed", F.expr("ai_parse_document(content)"))
        .withColumn("_elements", F.expr(f"TRY_CAST(_parsed:document:elements AS {_ELEMENTS_TYPE})"))
        .withColumn("_errors", F.expr(f"TRY_CAST(_parsed:error_status AS {_ERROR_STATUS_TYPE})"))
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
        .withColumn("extraction_method_used", F.lit("ai_parse_document"))
    )

    parsed = parsed.withColumn(
        "extraction_status",
        F.when(F.size(F.coalesce(F.col("_errors"), F.array())) > 0, F.lit("corrupt"))
        .when(F.col("full_text").isNull() | (F.length(F.col("full_text")) == 0), F.lit("empty"))
        .otherwise(F.lit("success")),
    )

    return parsed.drop("_parsed", "_elements", "_errors")
