"""
custom_extraction: the explicit, narrow exception to "Databricks-native
or Azure-native only" extraction. Scoped ONLY to formats neither
ai_parse_document nor Azure AI Document Intelligence covers:

- xlsx/xls: ai_parse_document rejects xlsx outright (confirmed
  empirically: "Unsupported file format: xlsx"); Document Intelligence
  is a layout/OCR service, not a spreadsheet parser. Neither is a page-
  layout document, which is what both services are built for.
- text: there's nothing to "parse" -- it's already text. Routing a
  plain-text file through either service would be paying for a decode
  that needs no library at all.

pdf/docx/pptx are NOT handled here -- those go through ai_parse_document
or azure_document_intelligence exclusively (see extraction_pipeline.py's
three-way dispatch). This is NOT a fallback for when the native options
fail on a document they're supposed to handle -- it's a fixed, narrow
set of formats those services were never going to support.
"""
import io
from dataclasses import dataclass, field
from typing import Optional

import xlrd
from openpyxl import load_workbook


@dataclass
class ExtractionSection:
    heading: Optional[str]
    text: str
    position: int


@dataclass
class ExtractionResult:
    status: str  # "success" | "empty" | "corrupt"
    full_text: str
    sections: list[ExtractionSection] = field(default_factory=list)
    error_message: Optional[str] = None


def _extract_xlsx(content: bytes) -> ExtractionResult:
    try:
        wb = load_workbook(io.BytesIO(content), data_only=True)
    except Exception as e:
        return ExtractionResult(status="corrupt", full_text="", error_message=str(e))

    sections, full_text_parts, position = [], [], 0
    for sheet in wb.worksheets:
        rows = list(sheet.iter_rows(values_only=True))
        if not rows:
            continue
        header = [str(c) if c is not None else "" for c in rows[0]]
        for row in rows[1:]:
            row_values = [str(c) if c is not None else "" for c in row]
            row_text = ", ".join(f"{h}: {v}" for h, v in zip(header, row_values) if v)
            if not row_text:
                continue
            sections.append(ExtractionSection(heading=sheet.title, text=row_text, position=position))
            full_text_parts.append(row_text)
            position += 1

    full_text = "\n".join(full_text_parts).strip()
    status = "success" if full_text else "empty"
    return ExtractionResult(status=status, full_text=full_text, sections=sections)


def _extract_xls_legacy(content: bytes) -> ExtractionResult:
    """Legacy binary .xls format -- openpyxl only handles .xlsx, hence
    xlrd specifically for this one. xlrd dropped .xlsx support in newer
    versions but kept .xls, which is exactly the format this handles."""
    try:
        wb = xlrd.open_workbook(file_contents=content)
    except Exception as e:
        return ExtractionResult(status="corrupt", full_text="", error_message=str(e))

    sections, full_text_parts, position = [], [], 0
    for sheet in wb.sheets():
        if sheet.nrows == 0:
            continue
        header = [str(c) if c is not None else "" for c in sheet.row_values(0)]
        for row_idx in range(1, sheet.nrows):
            row_values = [str(c) if c is not None else "" for c in sheet.row_values(row_idx)]
            row_text = ", ".join(f"{h}: {v}" for h, v in zip(header, row_values) if v)
            if not row_text:
                continue
            sections.append(ExtractionSection(heading=sheet.name, text=row_text, position=position))
            full_text_parts.append(row_text)
            position += 1

    full_text = "\n".join(full_text_parts).strip()
    status = "success" if full_text else "empty"
    return ExtractionResult(status=status, full_text=full_text, sections=sections)


def _extract_text(content: bytes) -> ExtractionResult:
    try:
        text = content.decode("utf-8").strip()
    except UnicodeDecodeError as e:
        return ExtractionResult(status="corrupt", full_text="", error_message=str(e))

    status = "success" if text else "empty"
    sections = [ExtractionSection(heading=None, text=text, position=0)] if text else []
    return ExtractionResult(status=status, full_text=text, sections=sections)


_HANDLERS = {
    "xlsx": _extract_xlsx,
    "xls": _extract_xls_legacy,
    "text": _extract_text,
}


def custom_extraction(file_type: str, content: bytes) -> ExtractionResult:
    handler = _HANDLERS.get(file_type)
    if handler is None:
        return ExtractionResult(
            status="corrupt", full_text="",
            error_message=f"custom_extraction has no handler for file_type={file_type}",
        )
    return handler(content)
