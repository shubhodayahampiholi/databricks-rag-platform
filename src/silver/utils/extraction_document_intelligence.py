"""
Extraction via Azure AI Document Intelligence -- one of two primary
engines for pdf/docx/pptx (alongside ai_parse_document), not just an OCR
fallback for scanned PDFs. Which engine a given path/file_type actually
uses is a team config decision (src/silver/config/extraction.yml),
driven by regulatory/compliance requirements in some regions and
extraction-quality preference in others -- see project history.

This function has NOT been executed against a real Azure resource -- no
credentials or endpoint are available in the environment this was
authored in (the `platform-document-intelligence` secret scope doesn't
exist in the test workspace this was verified against). Unlike
ai_parse_document, which was confirmed live, this one is written
correctly to the best of current documentation, not verified by running
it. Two things specifically worth checking before first real use:

1. The exact parameter name for passing raw bytes to begin_analyze_document
   -- this has varied across SDK versions in what could be confirmed;
   check against the actual installed azure-ai-documentintelligence
   version's signature.
2. Serverless compute has its own outbound network egress controls --
   confirm the Document Intelligence endpoint is reachable from the
   pipeline's serverless compute before assuming this works in production.
"""
from azure.ai.documentintelligence import DocumentIntelligenceClient
from azure.core.credentials import AzureKeyCredential

from utils.custom_extraction import ExtractionResult, ExtractionSection

# Databricks secret scope holding the Document Intelligence endpoint and
# key. Provisioned once per platform, not per team -- see PREREQUISITES.md.
SECRET_SCOPE = "platform-document-intelligence"


def _get_client() -> DocumentIntelligenceClient:
    endpoint = dbutils.secrets.get(scope=SECRET_SCOPE, key="endpoint")
    api_key = dbutils.secrets.get(scope=SECRET_SCOPE, key="api_key")
    return DocumentIntelligenceClient(
        endpoint=endpoint, credential=AzureKeyCredential(api_key)
    )


def azure_document_intelligence(content: bytes) -> ExtractionResult:
    """
    Uses the "prebuilt-read" model -- OCR plus plain text, without
    "prebuilt-layout"'s added cost/complexity of also extracting tables
    and structure, since chunking handles structure separately. Worth
    revisiting if richer structure (comparable to ai_parse_document's
    per-element output) turns out to matter once this is actually
    tested against a real resource -- not changed here without being
    able to verify either choice against live behavior.
    """
    try:
        client = _get_client()
        # NOTE: verify this parameter name against the installed SDK
        # version -- some versions expect `body=content` directly for
        # bytes, others expect a wrapped request object.
        poller = client.begin_analyze_document("prebuilt-read", body=content)
        result = poller.result()
    except Exception as e:
        return ExtractionResult(status="corrupt", full_text="", error_message=str(e))

    sections = []
    full_text_parts = []
    for page_num, page in enumerate(result.pages or []):
        page_text = "\n".join(line.content for line in (page.lines or []))
        sections.append(
            ExtractionSection(heading=None, text=page_text, position=page_num)
        )
        full_text_parts.append(page_text)

    full_text = "\n\n".join(full_text_parts).strip()
    status = "success" if full_text else "empty"
    return ExtractionResult(status=status, full_text=full_text, sections=sections)
