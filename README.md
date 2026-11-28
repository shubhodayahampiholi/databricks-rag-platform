# databricks-rag-platform

A reference implementation of a governed, multi-tenant RAG platform on
Databricks — ingestion through evaluation. Verified against a real
Databricks workspace (AWS-backed; the platform itself is not Azure-
specific, though one extraction engine optionally uses Azure AI Document
Intelligence — see below).

## What this is

A working bundle definition and pipeline codebase. **Read
[`docs/DESIGN.md`](docs/DESIGN.md) first, specifically its "Status" section
at the top** — large parts of the original design were replaced, not just
implemented, once building bronze and silver against a real workspace
surfaced structural problems with the original plan (Lakeflow Declarative
Pipelines, Azure/ADLS assumptions, and a since-redesigned access-control
model all changed). The design doc's status section tells you precisely
which parts below are built-and-verified versus still the original,
un-reconciled plan.

## Structure
```
├── docs/DESIGN.md         # architecture, rationale, and current build status
├── notebooks/              # 00_create_tables.sql -- idempotent DDL bootstrap
├── src/
│   ├── bronze/             # volume_to_bronze_ingestion.py, reconcile_deletions.py,
│   │                           utils/ (scd2.py, deletion.py), config/
│   ├── silver/             # parsing_pipeline.py, document_extracts_pipeline.py,
│   │                           utils/ (scd1.py, the three parsing engines,
│   │                           parsing_config.py, document_extracts.py), config/
│   ├── access/             # utils/scope.py -- generic, cross-layer scope
│   │                           computation (not owned by bronze or silver)
│   ├── metadata/           # config/source_metadata.yml -- per-team retrieval
│   │                           facets, manual, not security-relevant
│   └── gold/                # chunking_pipeline.py (chunking only -- no embedding
│   │                           step exists yet), utils/chunking.py, config/
│   │                           (the old embedding_pipeline.py/create_index.py
│   │                           cluster was dead Lakeflow-era code, removed)
├── resources/               # rag_pipeline_job.yml -- one Databricks Job:
│   │                           create_tables -> bronze_ingest ->
│   │                           reconcile_deletions -> silver_process ->
│   │                           silver_document_extracts -> gold_chunking
├── config/unitycatalog.yml  # per-team bundle variables (catalog/schema/volume)
└── databricks.yml           # root bundle definition
```

## Getting started

See [`PREREQUISITES.md`](PREREQUISITES.md) — note it still describes the
original Azure/ADLS assumptions; `docs/DESIGN.md`'s own Prerequisites
section reflects what was actually provisioned.

## Status

See `docs/DESIGN.md`'s "Status, read this first" section — bronze, silver
(parsing + extraction), and gold's chunking step are built and verified
against real documents. Embedding, retrieval, and evaluation are not yet
built.