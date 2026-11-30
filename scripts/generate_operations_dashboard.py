"""
Generates src/operations/rag_operations_dashboard.lvdash.json.

Run this and commit the output whenever a widget/dataset needs to change --
the .lvdash.json is generated, not hand-edited, so the SQL defining every
metric lives here in version control as readable Python/SQL rather than
inline inside a 600-line JSON blob.
"""
import json

# NOTE: the bundle CLI's variable substitution does not work inside the
# serialized dashboard JSON body (confirmed empirically -- "${var.x}" in
# queryLines trips "invalid dependency ... no such node" at deploy time,
# not validate time). These are resolved at generation time instead, so
# re-run this script with the right values if the catalog/schema ever
# changes.
CATALOG = "customer360_catlg"
SCHEMA = "stravito"


def q(sql: str) -> list:
    return [line + "\n" for line in sql.strip("\n").split("\n")]


DATASETS = [
    # --- Page 1: Volume & Ingestion (bronze) ---
    {
        "name": "bronze_overview",
        "displayName": "Bronze Overview",
        "query": f"""
SELECT
  COUNT(*) AS total_active_files,
  COUNT(DISTINCT file_type) AS unique_file_types,
  SUM(file_size) AS total_size_bytes,
  SUM(CASE WHEN in_scope THEN 1 ELSE 0 END) AS in_scope_files,
  SUM(CASE WHEN NOT in_scope THEN 1 ELSE 0 END) AS out_of_scope_files
FROM {CATALOG}.{SCHEMA}.bronze_documents
WHERE valid_to IS NULL AND NOT is_deleted
""",
    },
    {
        "name": "bronze_by_type",
        "displayName": "Bronze Files by Type",
        "query": f"""
SELECT
  file_type,
  in_scope,
  COUNT(*) AS file_count,
  SUM(file_size) AS total_size_bytes,
  AVG(file_size) AS avg_size_bytes
FROM {CATALOG}.{SCHEMA}.bronze_documents
WHERE valid_to IS NULL AND NOT is_deleted
GROUP BY file_type, in_scope
ORDER BY file_count DESC
""",
    },
    {
        "name": "bronze_changes",
        "displayName": "Bronze Deletes & Overwrites",
        "query": f"""
SELECT
  (SELECT COUNT(*) FROM {CATALOG}.{SCHEMA}.bronze_deletion_audit) AS total_deletes,
  (SELECT COUNT(*) FROM {CATALOG}.{SCHEMA}.bronze_documents WHERE valid_to IS NOT NULL) AS total_overwrites,
  (SELECT COUNT(*) FROM {CATALOG}.{SCHEMA}.bronze_deletion_audit
     WHERE detected_deleted_at >= CURRENT_TIMESTAMP - INTERVAL 7 DAYS) AS deletes_7d,
  (SELECT COUNT(*) FROM {CATALOG}.{SCHEMA}.bronze_documents
     WHERE valid_to >= CURRENT_TIMESTAMP - INTERVAL 7 DAYS) AS overwrites_7d
""",
    },
    {
        "name": "bronze_ingestion_timeline",
        "displayName": "Bronze Ingestion Timeline",
        "query": f"""
SELECT
  DATE_TRUNC('day', ingestion_timestamp) AS ingestion_day,
  COUNT(*) AS files_ingested
FROM {CATALOG}.{SCHEMA}.bronze_documents
WHERE ingestion_timestamp >= CURRENT_TIMESTAMP - INTERVAL 7 DAYS
GROUP BY DATE_TRUNC('day', ingestion_timestamp)
ORDER BY ingestion_day
""",
    },
    {
        "name": "bronze_oversized",
        "displayName": "Bronze Oversized Files",
        # Bronze-level: files whose content was never read at all because
        # Spark's binaryFile source can't represent anything over
        # max_capture_size_mb (see bronze_oversized_files' own DDL
        # comment). Earlier and more accurate than silver's
        # SKIPPED_MAX_SIZE for "too big to even capture" -- that one only
        # ever ran against files bronze had already stored.
        "query": f"""
SELECT
  COUNT(*) AS currently_oversized,
  SUM(CASE WHEN detected_at >= CURRENT_TIMESTAMP - INTERVAL 7 DAYS THEN 1 ELSE 0 END) AS newly_detected_7d,
  SUM(file_size) AS total_oversized_bytes
FROM {CATALOG}.{SCHEMA}.bronze_oversized_files
WHERE valid_to IS NULL
""",
    },
    {
        "name": "bronze_oversized_by_type",
        "displayName": "Bronze Oversized Files by Type",
        "query": f"""
SELECT
  file_type,
  COUNT(*) AS file_count,
  SUM(file_size) AS total_size_bytes
FROM {CATALOG}.{SCHEMA}.bronze_oversized_files
WHERE valid_to IS NULL
GROUP BY file_type
ORDER BY file_count DESC
""",
    },
    # --- Page 2: Parsing Health (silver, 7-day window) ---
    {
        "name": "parsing_health_7d",
        "displayName": "Parsing Health (7d)",
        "query": f"""
SELECT
  SUM(CASE WHEN parse_status = 'SKIPPED_MAX_SIZE' THEN 0 ELSE 1 END) AS parsing_failures_7d,
  SUM(CASE WHEN parse_status = 'SKIPPED_MAX_SIZE' THEN 1 ELSE 0 END) AS oversized_files_7d
FROM {CATALOG}.{SCHEMA}.silver_parse_failures
WHERE parsed_at >= CURRENT_TIMESTAMP - INTERVAL 7 DAYS
""",
    },
    {
        "name": "failure_breakdown_7d",
        "displayName": "Failure Breakdown (7d)",
        "query": f"""
SELECT
  parse_status,
  COUNT(*) AS n
FROM {CATALOG}.{SCHEMA}.silver_parse_failures
WHERE parsed_at >= CURRENT_TIMESTAMP - INTERVAL 7 DAYS
  AND parse_status != 'SKIPPED_MAX_SIZE'
GROUP BY parse_status
ORDER BY n DESC
""",
    },
    {
        "name": "recent_failures_7d",
        "displayName": "Recent Failures (7d)",
        "query": f"""
SELECT
  parsed_at,
  file_name,
  parsing_method_used,
  parse_status,
  error_message
FROM {CATALOG}.{SCHEMA}.silver_parse_failures
WHERE parsed_at >= CURRENT_TIMESTAMP - INTERVAL 7 DAYS
  AND parse_status != 'SKIPPED_MAX_SIZE'
ORDER BY parsed_at DESC
LIMIT 100
""",
    },
    # --- Page 3: Gold / Embedding Pipeline ---
    {
        "name": "gold_coverage",
        "displayName": "Gold Coverage",
        "query": f"""
WITH silver_success AS (
  SELECT doc_id FROM {CATALOG}.{SCHEMA}.silver_documents
  WHERE parse_status = 'success' AND NOT is_deleted
)
SELECT
  (SELECT COUNT(*) FROM silver_success) AS silver_success_docs,
  (SELECT COUNT(DISTINCT doc_id) FROM {CATALOG}.{SCHEMA}.gold_document_chunks) AS chunked_docs,
  (SELECT COUNT(DISTINCT doc_id) FROM {CATALOG}.{SCHEMA}.gold_embeddings) AS embedded_docs,
  (SELECT COUNT(*) FROM {CATALOG}.{SCHEMA}.gold_document_chunks) AS total_chunks,
  (SELECT COUNT(DISTINCT chunk_id) FROM {CATALOG}.{SCHEMA}.gold_document_chunks) AS distinct_chunk_ids,
  (SELECT COUNT(*) FROM {CATALOG}.{SCHEMA}.gold_embeddings) AS total_embeddings,
  (SELECT COUNT(DISTINCT chunk_id) FROM {CATALOG}.{SCHEMA}.gold_embeddings) AS distinct_embedding_chunk_ids
""",
    },
    {
        "name": "gold_pipeline_backlog",
        "displayName": "Gold Pipeline Backlog",
        # Mirrors the exact candidate-selection query each stage's own
        # pipeline script runs against pipeline_watermarks, so this number
        # is "how many docs would be picked up by the next run", not an
        # approximation.
        "query": f"""
WITH silver_success AS (
  SELECT doc_id, parsed_at FROM {CATALOG}.{SCHEMA}.silver_documents
  WHERE parse_status = 'success' AND NOT is_deleted
)
SELECT 'gold_document_chunks' AS stage, COUNT(*) AS backlog_docs
FROM silver_success s
LEFT JOIN (
  SELECT doc_id, source_timestamp AS last_checked
  FROM {CATALOG}.{SCHEMA}.pipeline_watermarks
  WHERE stage = 'gold_document_chunks'
) w ON s.doc_id = w.doc_id
WHERE w.last_checked IS NULL OR s.parsed_at > w.last_checked
UNION ALL
SELECT 'gold_embeddings' AS stage, COUNT(*) AS backlog_docs
FROM silver_success s
LEFT JOIN (
  SELECT doc_id, source_timestamp AS last_checked
  FROM {CATALOG}.{SCHEMA}.pipeline_watermarks
  WHERE stage = 'gold_embeddings'
) w ON s.doc_id = w.doc_id
WHERE w.last_checked IS NULL OR s.parsed_at > w.last_checked
""",
    },
    # --- Page 4: AI Cost ---
    {
        "name": "ai_cost_by_endpoint",
        "displayName": "AI Cost by Endpoint (this project only)",
        # usage_metadata.endpoint_name is filtered to this project's own
        # three model-serving endpoints. The shared Databricks account has
        # other, unrelated endpoints (claim-clearance-search,
        # contract_intel_endpoint, adverse_event_triage_vs) billed on the
        # same SKU that would massively overstate this project's AI spend
        # if not excluded -- confirmed live, see docs/DESIGN.md.
        "query": f"""
SELECT
  usage_metadata.endpoint_name AS endpoint_name,
  COUNT(*) AS n_calls,
  SUM(usage_quantity) AS total_dbu,
  SUM(usage_quantity) * 0.07 AS approx_usd,
  MIN(usage_start_time) AS first_seen,
  MAX(usage_end_time) AS last_seen
FROM system.billing.usage
WHERE usage_metadata.endpoint_name IN (
  'databricks-ai-parse-document', 'databricks-ai-extract', 'databricks-gte-large-en'
)
GROUP BY usage_metadata.endpoint_name
ORDER BY total_dbu DESC
""",
    },
    {
        "name": "ai_cost_timeline_30d",
        "displayName": "AI Cost Trend (30d)",
        "query": f"""
SELECT
  DATE_TRUNC('day', usage_start_time) AS usage_day,
  SUM(usage_quantity) * 0.07 AS approx_usd
FROM system.billing.usage
WHERE usage_metadata.endpoint_name IN (
  'databricks-ai-parse-document', 'databricks-ai-extract', 'databricks-gte-large-en'
)
AND usage_start_time >= CURRENT_TIMESTAMP - INTERVAL 30 DAYS
GROUP BY DATE_TRUNC('day', usage_start_time)
ORDER BY usage_day
""",
    },
]


def counter(name, title, dataset, field, fmt=None):
    enc = {"value": {"fieldName": field}}
    if fmt:
        enc["value"]["displayName"] = field
    return {
        "widget": {
            "name": name,
            "queries": [{
                "name": "main_query",
                "query": {
                    "datasetName": dataset,
                    "fields": [{"name": field, "expression": f"`{field}`"}],
                    "disaggregated": True,
                },
            }],
            "spec": {
                "version": 2,
                "frame": {"title": title, "showTitle": True},
                "widgetType": "counter",
                "encodings": enc,
                "data": {"queryName": "main_query"},
            },
        },
    }


def bar(name, title, dataset, x, y, color=None, fields=None):
    fields = fields or ([x, y, color] if color else [x, y])
    encodings = {
        "x": {"fieldName": x, "scale": {"type": "categorical"}},
        "y": {"fieldName": y, "scale": {"type": "quantitative"}},
    }
    if color:
        encodings["color"] = {"fieldName": color, "scale": {"type": "categorical"}}
    return {
        "widget": {
            "name": name,
            "queries": [{
                "name": "main_query",
                "query": {
                    "datasetName": dataset,
                    "fields": [{"name": f, "expression": f"`{f}`"} for f in fields],
                    "disaggregated": True,
                },
            }],
            "spec": {
                "version": 3,
                "frame": {"title": title, "showTitle": True},
                "widgetType": "bar",
                "encodings": encodings,
                "data": {"queryName": "main_query"},
            },
        },
    }


def line(name, title, dataset, x, y, fields=None):
    fields = fields or [x, y]
    return {
        "widget": {
            "name": name,
            "queries": [{
                "name": "main_query",
                "query": {
                    "datasetName": dataset,
                    "fields": [{"name": f, "expression": f"`{f}`"} for f in fields],
                    "disaggregated": True,
                },
            }],
            "spec": {
                "version": 3,
                "frame": {"title": title, "showTitle": True},
                "widgetType": "line",
                "encodings": {
                    "x": {"fieldName": x, "scale": {"type": "temporal"}},
                    "y": {"fieldName": y, "scale": {"type": "quantitative"}},
                },
                "data": {"queryName": "main_query"},
            },
        },
    }


def table(name, title, dataset, columns):
    return {
        "widget": {
            "name": name,
            "queries": [{
                "name": "main_query",
                "query": {
                    "datasetName": dataset,
                    "fields": [{"name": c, "expression": f"`{c}`"} for c in columns],
                    "disaggregated": True,
                },
            }],
            "spec": {
                "version": 2,
                "frame": {"title": title, "showTitle": True},
                "widgetType": "table",
                "encodings": {
                    "columns": [{"fieldName": c, "useForSearch": False} for c in columns]
                },
                "data": {"queryName": "main_query"},
            },
        },
    }


def place(widget, x, y, w, h):
    widget["position"] = {"x": x, "y": y, "width": w, "height": h}
    return widget


PAGE_1 = [
    place(counter("total_active_files", "Total Active Files", "bronze_overview", "total_active_files"), 0, 0, 2, 4),
    place(counter("total_size", "Total Size (bytes)", "bronze_overview", "total_size_bytes"), 2, 0, 2, 4),
    place(counter("in_scope", "In-Scope Files", "bronze_overview", "in_scope_files"), 4, 0, 2, 4),
    place(counter("out_of_scope", "Out-of-Scope Files", "bronze_overview", "out_of_scope_files"), 6, 0, 2, 4),
    place(counter("total_deletes", "Total Deletes Detected", "bronze_changes", "total_deletes"), 8, 0, 2, 4),
    place(counter("total_overwrites", "Total Overwrites", "bronze_changes", "total_overwrites"), 10, 0, 2, 4),
    place(bar("files_by_type", "Active Files by Type", "bronze_by_type", "file_type", "file_count", "in_scope"), 0, 4, 6, 8),
    place(bar("size_by_type", "Storage by File Type (bytes)", "bronze_by_type", "file_type", "total_size_bytes"), 6, 4, 6, 8),
    place(line("ingestion_trend", "Ingestion Trend (7d)", "bronze_ingestion_timeline", "ingestion_day", "files_ingested"), 0, 12, 12, 8),
    place(counter("currently_oversized", "Currently Oversized Files (uncaptured)", "bronze_oversized", "currently_oversized"), 0, 20, 3, 4),
    place(counter("oversized_new_7d", "Newly Detected Oversized (7d)", "bronze_oversized", "newly_detected_7d"), 3, 20, 3, 4),
    place(counter("oversized_bytes", "Total Oversized Bytes (uncaptured)", "bronze_oversized", "total_oversized_bytes"), 6, 20, 3, 4),
    place(bar("oversized_by_type", "Oversized Files by Type", "bronze_oversized_by_type", "file_type", "file_count"), 0, 24, 6, 8),
]

PAGE_2 = [
    place(counter("parsing_failures_7d", "Parsing Failures (7d)", "parsing_health_7d", "parsing_failures_7d"), 0, 0, 3, 4),
    place(counter("oversized_7d", "Oversized Files Encountered (7d)", "parsing_health_7d", "oversized_files_7d"), 3, 0, 3, 4),
    place(bar("failure_reasons", "Failure Reasons (7d)", "failure_breakdown_7d", "parse_status", "n"), 6, 0, 6, 8),
    place(table("recent_failures", "Recent Parsing Failures (7d, excl. oversized)", "recent_failures_7d",
                ["parsed_at", "file_name", "parsing_method_used", "parse_status", "error_message"]), 0, 8, 12, 10),
]

PAGE_3 = [
    place(counter("silver_success_docs", "Silver Success Docs", "gold_coverage", "silver_success_docs"), 0, 0, 2, 4),
    place(counter("chunked_docs", "Docs Chunked", "gold_coverage", "chunked_docs"), 2, 0, 2, 4),
    place(counter("embedded_docs", "Docs Embedded", "gold_coverage", "embedded_docs"), 4, 0, 2, 4),
    place(counter("total_chunks", "Total Chunks", "gold_coverage", "total_chunks"), 6, 0, 2, 4),
    place(counter("distinct_chunk_ids", "Distinct chunk_id (should match Total Chunks)", "gold_coverage", "distinct_chunk_ids"), 8, 0, 2, 4),
    place(counter("total_embeddings", "Total Embeddings", "gold_coverage", "total_embeddings"), 10, 0, 2, 4),
    place(table("backlog_table", "Backlog by Stage (docs due next run)", "gold_pipeline_backlog", ["stage", "backlog_docs"]), 0, 4, 12, 8),
]

PAGE_4 = [
    place(counter("total_ai_calls", "AI Calls (lifetime, this project)", "ai_cost_by_endpoint", "n_calls"), 0, 0, 3, 4),
    place(table("cost_by_endpoint", "AI Cost by Endpoint (this project only -- unrelated shared-account endpoints excluded)",
                "ai_cost_by_endpoint", ["endpoint_name", "n_calls", "total_dbu", "approx_usd", "first_seen", "last_seen"]), 0, 4, 12, 8),
    place(line("cost_trend", "AI Cost Trend, approx USD (30d)", "ai_cost_timeline_30d", "usage_day", "approx_usd"), 0, 12, 12, 8),
]

PAGES = [
    {"name": "volume_ingestion", "displayName": "Volume & Ingestion", "layout": PAGE_1, "pageType": "PAGE_TYPE_CANVAS", "layoutVersion": 1},
    {"name": "parsing_health", "displayName": "Parsing Health", "layout": PAGE_2, "pageType": "PAGE_TYPE_CANVAS", "layoutVersion": 1},
    {"name": "gold_pipeline", "displayName": "Gold & Embedding Pipeline", "layout": PAGE_3, "pageType": "PAGE_TYPE_CANVAS", "layoutVersion": 1},
    {"name": "ai_cost", "displayName": "AI Cost", "layout": PAGE_4, "pageType": "PAGE_TYPE_CANVAS", "layoutVersion": 1},
]

dashboard = {
    "datasets": [
        {
            "name": d["name"],
            "displayName": d["displayName"],
            "queryLines": q(d["query"]),
        }
        for d in DATASETS
    ],
    "pages": PAGES,
    "uiSettings": {
        "theme": {"widgetHeaderAlignment": "ALIGNMENT_UNSPECIFIED"},
        "applyModeEnabled": False,
    },
}

out_path = "src/operations/rag_operations_dashboard.lvdash.json"
with open(out_path, "w") as f:
    json.dump(dashboard, f, indent=2)
print(f"wrote {out_path}")
