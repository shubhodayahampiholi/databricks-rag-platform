"""
Assembling silver_document_extracts' element rows into
gold_document_chunks' retrieval-ready chunks. One chunk-candidate group
per slide/section/sheet (depending on file_type), each packed into one
or more sub-chunks (parts) under max_chunk_chars, each part carrying
the full header (Document/Location/Title/Section) re-injected.

Grouping strategy is selected by file_type, not group_key or
parsing_method_used -- ai_parse_document alone covers both pptx
(slide-grain) and pdf/docx (section-grain), so neither of those columns
can distinguish the two on its own (see docs/DESIGN.md):

- pptx/ppt: one group per group_key (slide). element_role == "body"
  rows (ordered by position) form the body; the slide's title/
  section_header row (real or carried-forward -- both are valid here,
  since the carry-forward mechanism was built specifically to make
  every slide's header readily available without a cross-slide lookup)
  becomes the header.
- pdf/docx: a page is pagination, not a semantic boundary -- confirmed
  live against real multi-page documents (one page carried five
  distinct real section_headers; another section continued onto a page
  with no header of its own at all). Groups are built by walking REAL
  elements only (element_id IS NOT NULL -- carry-forward rows are
  skipped, since they answer "what's this page's header," not "where
  do sections start") in position order, starting a new group at every
  real title/section_header regardless of which group_key it falls in.
- xlsx/xls: one group per group_key (sheet name). No title/
  section_header concept exists for this engine at all.
- everything else (plain text): a single group for the whole document
  -- custom_parsing's text handler produces exactly one section, so
  there's nothing to group by; if that one unit alone exceeds budget,
  _split_oversized_unit's paragraph-then-hard-slice fallback handles it,
  the same code path oversized tables/figures would use.

Known, accepted characteristic, not yet solved: a pdf/docx with several
real section_header elements in rapid succession and little/no body
between them (confirmed live -- "Appendix 1", "Appendix 2", "Appendix 3"
appearing back-to-back) produces several small, header-only chunks.
Harmless (a query matching that header text still finds it) but not
optimal; merging tiny adjacent sections is a possible future
refinement, not built here.
"""
import datetime
import functools
import re

import pandas as pd
import yaml
from pyspark.sql import DataFrame
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, TimestampType,
)

GOLD_SCHEMA = StructType([
    StructField("chunk_id", StringType()),
    StructField("doc_id", StringType()),
    StructField("source_path", StringType()),
    StructField("file_name", StringType()),
    StructField("file_type", StringType()),
    StructField("directory_scope", StringType()),
    StructField("meta_department", StringType()),
    StructField("meta_region", StringType()),
    StructField("meta_product", StringType()),
    StructField("content_hash", StringType()),
    StructField("location_label", StringType()),
    StructField("title", StringType()),
    StructField("section_header", StringType()),
    StructField("part_index", IntegerType()),
    StructField("part_count", IntegerType()),
    StructField("chunk_text", StringType()),
    StructField("token_count_est", IntegerType()),
    StructField("created_at", TimestampType()),
])

_GOLD_COLUMNS = [f.name for f in GOLD_SCHEMA.fields]
_MIN_BODY_BUDGET = 200  # never let an unusually long header crowd out all body room


def load_chunking_config(config_path: str) -> dict:
    with open(config_path) as f:
        return yaml.safe_load(f) or {}


def _slug(label):
    if not label:
        return "doc"
    return re.sub(r"[^a-z0-9]+", "_", label.lower()).strip("_") or "doc"


def _estimate_tokens(text: str) -> int:
    return max(1, len(text) // 4)


def _build_header(file_name, location_label, title, section_header) -> str:
    lines = [
        f"Document: {file_name}",
        f"Location: {location_label or ''}",
        f"Title: {title or ''}",
        f"Section: {section_header or ''}",
        "---",
        "",
    ]
    return "\n".join(lines)


def _split_oversized_unit(text: str, max_chars: int):
    """Fallback for a single unit that alone exceeds max_chars -- e.g.
    a whole plain-text file (custom_parsing produces exactly one
    section for it) or an unusually long table/figure semantic_text.
    Splits on paragraph breaks first (never mid-sentence-block); only
    hard-slices at a character boundary as a last resort, for a single
    paragraph that's still too long on its own."""
    paragraphs = [p for p in text.split("\n\n") if p]
    if len(paragraphs) > 1:
        packs = _pack_units_to_budget(paragraphs, max_chars)
        return ["\n\n".join(pack) for pack in packs]
    return [text[i:i + max_chars] for i in range(0, len(text), max_chars)] or [text]


def _pack_units_to_budget(units: list, max_chars: int):
    """Greedily packs units (already-ordered semantic_text strings) into
    groups that each fit max_chars, joined later with "\\n\\n" -- never
    splitting inside one unit, only ever between units, except for the
    single-oversized-unit fallback above."""
    if not units:
        return [[]]

    packs = []
    current, current_len = [], 0
    for unit in units:
        unit_len = len(unit)
        if unit_len > max_chars:
            if current:
                packs.append(current)
                current, current_len = [], 0
            for sub in _split_oversized_unit(unit, max_chars):
                packs.append([sub])
            continue
        joiner_len = 2 if current else 0  # "\n\n"
        if current and current_len + joiner_len + unit_len > max_chars:
            packs.append(current)
            current, current_len = [], 0
            joiner_len = 0
        current.append(unit)
        current_len += joiner_len + unit_len

    if current:
        packs.append(current)
    return packs or [[]]


def _first_or_none(series: pd.Series):
    series = series.dropna()
    return series.iloc[0] if len(series) else None


def _gk_sort_key(gk):
    try:
        return (0, int(gk))
    except (TypeError, ValueError):
        return (1, str(gk))


def _assemble_slide_groups(pdf: pd.DataFrame):
    groups = []
    for group_key in sorted(pdf["group_key"].dropna().unique(), key=_gk_sort_key):
        g = pdf[pdf["group_key"] == group_key]
        title = _first_or_none(g.loc[g["element_type"] == "title", "raw_content"])
        section_header = _first_or_none(g.loc[g["element_type"] == "section_header", "raw_content"])
        body_units = list(
            g.loc[g["element_role"] == "body"].sort_values("position")["semantic_text"].dropna()
        )
        groups.append((f"Slide {group_key}", title, section_header, body_units))
    return groups


def _assemble_sheet_groups(pdf: pd.DataFrame):
    groups = []
    for group_key in sorted(pdf["group_key"].dropna().unique(), key=_gk_sort_key):
        g = pdf[pdf["group_key"] == group_key]
        body_units = list(
            g.loc[g["element_role"] == "body"].sort_values("position")["semantic_text"].dropna()
        )
        groups.append((f"Sheet: {group_key}", None, None, body_units))
    return groups


def _assemble_text_groups(pdf: pd.DataFrame):
    body_units = list(
        pdf.loc[pdf["element_role"] == "body"].sort_values("position")["semantic_text"].dropna()
    )
    if not body_units:
        return []
    return [("", None, None, body_units)]


def _assemble_section_groups(pdf: pd.DataFrame):
    """pdf/docx only -- see module docstring. Walks real elements only
    (element_id IS NOT NULL), in position order, starting a new group
    at every real title/section_header. Deliberately keeps whichever of
    title/section_header wasn't just replaced carried over from the
    previous group -- title is the coarser, less-frequently-changing
    label; section_header the finer one underneath it."""
    real = pdf[pdf["element_id"].notna()].sort_values("position")

    groups = []
    current_title, current_section = None, None
    current_body = []
    span_start, span_end = None, None
    started = False

    def _flush():
        nonlocal current_body, span_start, span_end, started
        if not started:
            return
        if span_start is None:
            label = ""
        elif span_start == span_end:
            label = f"Page {span_start}"
        else:
            label = f"Page {span_start}-{span_end}"
        groups.append((label, current_title, current_section, list(current_body)))
        current_body, span_start, span_end, started = [], None, None, False

    for _, row in real.iterrows():
        element_type = row["element_type"]
        if element_type in ("title", "section_header"):
            if started:
                _flush()
            if element_type == "title":
                current_title = row["raw_content"]
            else:
                current_section = row["raw_content"]
            started = True
        elif row["element_role"] == "body":
            current_body.append(row["semantic_text"])
            started = True
        else:
            continue  # marginalia (page_footer/page_number/signature) -- not a boundary, not body

        group_key = row["group_key"]
        span_start = group_key if span_start is None else span_start
        span_end = group_key

    _flush()
    return [g for g in groups if g[3] or g[1] or g[2]]


_ASSEMBLERS = {
    "pptx": _assemble_slide_groups,
    "ppt": _assemble_slide_groups,
    "pdf": _assemble_section_groups,
    "docx": _assemble_section_groups,
    "xlsx": _assemble_sheet_groups,
    "xls": _assemble_sheet_groups,
}


def _chunk_one_document(pdf: pd.DataFrame, max_chunk_chars: int) -> pd.DataFrame:
    if pdf.empty:
        return pd.DataFrame(columns=_GOLD_COLUMNS)

    doc_id = pdf["doc_id"].iloc[0]
    source_path = pdf["source_path"].iloc[0]
    file_name = pdf["file_name"].iloc[0]
    file_type = pdf["file_type"].iloc[0]
    directory_scope = pdf["directory_scope"].iloc[0]
    meta_department = pdf["meta_department"].iloc[0]
    meta_region = pdf["meta_region"].iloc[0]
    meta_product = pdf["meta_product"].iloc[0]
    content_hash = pdf["content_hash"].iloc[0]

    pdf = pdf.sort_values("position")
    assemble = _ASSEMBLERS.get(file_type, _assemble_text_groups)
    groups = assemble(pdf)

    now = datetime.datetime.utcnow()
    rows = []
    for group_index, (location_label, title, section_header, body_units) in enumerate(groups):
        header = _build_header(file_name, location_label, title, section_header)
        body_budget = max(max_chunk_chars - len(header), _MIN_BODY_BUDGET)
        packs = _pack_units_to_budget(body_units, body_budget)
        part_count = len(packs)
        for part_index, pack in enumerate(packs):
            chunk_text = header + "\n\n".join(pack)
            rows.append({
                # group_index, not just location_label, is what makes this
                # unique -- confirmed live as a real bug, not theoretical:
                # multiple distinct section-groups commonly share the same
                # location_label (e.g. several resume sections all on
                # "Page 0"), and part_index alone only disambiguates a
                # SPLIT within one group, never across different groups
                # that happen to carry the same label.
                "chunk_id": f"{doc_id}_{group_index}_{_slug(location_label)}_{part_index}",
                "doc_id": doc_id,
                "source_path": source_path,
                "file_name": file_name,
                "file_type": file_type,
                "directory_scope": directory_scope,
                "meta_department": meta_department,
                "meta_region": meta_region,
                "meta_product": meta_product,
                "content_hash": content_hash,
                "location_label": location_label,
                "title": title,
                "section_header": section_header,
                "part_index": part_index,
                "part_count": part_count,
                "chunk_text": chunk_text,
                "token_count_est": _estimate_tokens(chunk_text),
                "created_at": now,
            })

    if not rows:
        return pd.DataFrame(columns=_GOLD_COLUMNS)
    return pd.DataFrame(rows)[_GOLD_COLUMNS]


def chunk_documents(df: DataFrame, max_chunk_chars: int) -> DataFrame:
    """df: silver_document_extracts rows joined with their silver_documents
    metadata (source_path/file_name/file_type/directory_scope/meta_*/
    content_hash). Runs the grouping/packing per doc_id on executors via
    applyInPandas, not collected to the driver -- extract rows are
    lightweight text, but this still parallelizes the assembly itself
    across however many documents are in the batch."""
    if df.isEmpty():
        return df.sparkSession.createDataFrame([], GOLD_SCHEMA)

    func = functools.partial(_chunk_one_document, max_chunk_chars=max_chunk_chars)
    return df.groupBy("doc_id").applyInPandas(func, schema=GOLD_SCHEMA)
