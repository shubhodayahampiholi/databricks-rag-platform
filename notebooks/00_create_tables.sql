-- Databricks notebook source
-- Bootstrap DDL for the RAG platform's bronze/silver/governance tables.
-- Idempotent: safe to re-run (CREATE TABLE IF NOT EXISTS throughout) --
-- this is the first task in the end-to-end job, every run.
--
-- Catalog, schema, and the source volume are NOT created here -- this
-- workspace's "Default Storage" model requires catalog creation through
-- the UI (CREATE CATALOG via SQL/API fails without an explicit storage
-- root, confirmed empirically), so that's a one-time manual setup step,
-- not part of this repeatable bootstrap.

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA IDENTIFIER(:schema);

-- COMMAND ----------

-- Bronze: source of truth. Every file version ever captured, full
-- history retained via manual SCD2 (valid_from/valid_to; current =
-- valid_to IS NULL, no separate boolean -- the two would always move
-- in lockstep, which just means one is redundant) -- see
-- src/bronze/utils/scd2.py for the merge logic that maintains this.
CREATE TABLE IF NOT EXISTS bronze_documents (
  doc_id                STRING,
  content                BINARY,
  source_path            STRING,
  file_name              STRING,
  file_size              BIGINT,
  file_modification_time TIMESTAMP,
  ingestion_timestamp    TIMESTAMP,
  content_hash           STRING,
  file_type              STRING,
  in_scope               BOOLEAN,
  is_deleted             BOOLEAN,
  valid_from             TIMESTAMP,
  valid_to               TIMESTAMP
) USING DELTA;

-- COMMAND ----------

-- Files whose content exceeds ingestion_scope.yml's max_capture_size_mb
-- never get a bronze_documents row at all -- Spark's binaryFile source
-- reads a file's full bytes into a single Array[Byte]-backed column
-- value, which has a hard ~2GB ceiling (Int.MAX_VALUE) regardless of
-- cluster memory; confirmed live against a real >2GB file in the
-- source volume. No content/content_hash column here -- there are no
-- bytes to hash, and (source_path, file_size, file_modification_time)
-- is already a sufficient fingerprint for SCD2 sequencing without one.
--
-- SCD2 (valid_from/valid_to), same convention as bronze_documents, same
-- apply_scd2 merge logic -- this is "current state of files bronze
-- can't capture", tracked the same way bronze tracks files it can.
-- volume_to_bronze_ingestion.py keeps this in sync with
-- bronze_documents automatically: whichever table does NOT get a fresh
-- row for a doc_id this run, but had an open row from a previous run,
-- has that row closed (via close_resolved_rows) -- a file rectified
-- below max_capture_size_mb closes its row here and gets picked up by
-- the normal bronze_documents path with zero manual intervention, on
-- the very next scheduled run.
CREATE TABLE IF NOT EXISTS bronze_oversized_files (
  doc_id                 STRING,
  source_path            STRING,
  file_name              STRING,
  file_type              STRING,
  file_size              BIGINT,
  file_modification_time TIMESTAMP,
  detected_at            TIMESTAMP,
  in_scope               BOOLEAN,
  valid_from             TIMESTAMP,
  valid_to               TIMESTAMP
) USING DELTA;

-- COMMAND ----------

-- Append-only audit trail of every file this platform has detected as
-- removed from the volume -- Auto Loader can never see a deletion
-- itself, so a separate job (reconcile_deletions.py) writes here.
-- Append-only is a hard requirement, not a style choice: anything
-- downstream reading this incrementally breaks on a non-append change.
CREATE TABLE IF NOT EXISTS bronze_deletion_audit (
  source_path        STRING,
  detected_deleted_at TIMESTAMP
) USING DELTA;

-- COMMAND ----------

-- Silver: current state only, one row per doc_id, with parsed text
-- and the scope/metadata columns retrieval will eventually filter on.
-- raw_parsed_data preserves ai_parse_document's full VARIANT response
-- verbatim (NULL for the custom_extraction/azure_document_intelligence
-- paths, which never produce one) -- source of truth for re-deriving
-- full_text/sections differently later without re-running the parser.
-- No error_message here -- parse failures go to silver_parse_failures
-- instead (below), since a sparse column that's only ever populated on
-- failure doesn't belong on the table representing current, usable
-- state.
CREATE TABLE IF NOT EXISTS silver_documents (
  doc_id                STRING,
  source_path            STRING,
  file_name              STRING,
  file_type              STRING,
  content_hash           STRING,
  is_deleted             BOOLEAN,
  directory_scope        STRING,
  meta_department        STRING,
  meta_region            STRING,
  meta_product           STRING,
  parsing_method_used    STRING,
  parse_status           STRING,
  full_text              STRING,
  sections               ARRAY<STRUCT<heading: STRING, text: STRING, position: INT>>,
  raw_parsed_data        VARIANT,
  file_modification_time TIMESTAMP,
  ingestion_timestamp    TIMESTAMP,
  parsed_at              TIMESTAMP
) USING DELTA;

-- COMMAND ----------

-- Append-only log of parse attempts that didn't succeed --
-- deliberately separate from silver_documents (which is current-state-
-- only and would otherwise lose this the moment a file is re-attempted
-- or superseded). Every attempt is kept, even repeated failures for
-- the same file across runs -- this is a history, not a snapshot.
CREATE TABLE IF NOT EXISTS silver_parse_failures (
  doc_id               STRING,
  source_path          STRING,
  file_name            STRING,
  parsing_method_used  STRING,
  parse_status         STRING,
  error_message        STRING,
  parsed_at            TIMESTAMP
) USING DELTA;

-- COMMAND ----------

-- One row per element, not per document -- shredded from
-- silver_documents.raw_parsed_data (ai_parse_document) or .sections
-- (custom_parsing/azure_document_intelligence) by
-- document_extracts_pipeline.py. Full delete-then-insert per doc_id on
-- every rebuild, never a MERGE: element_id is assigned per-parse by
-- ai_parse_document and is NOT a stable key across a re-parse of a new
-- file version, so a keyed merge would orphan rows when an element
-- count shrinks between versions. "extracted_at", not "parsed_at" --
-- a deliberately different word from silver_documents' own timestamp,
-- since parsing (running an engine) and extraction (shredding a
-- successful parse into elements) are two distinct pipeline stages now.
CREATE TABLE IF NOT EXISTS silver_document_extracts (
  extract_id           STRING,
  doc_id               STRING,
  content_hash         STRING,
  parsing_method_used  STRING,
  group_key            STRING,
  element_id           INT,
  position             INT,
  element_type         STRING,
  element_role         STRING,
  raw_content          STRING,
  description          STRING,
  confidence           DOUBLE,
  content_shape        STRING,
  semantic_text        STRING,
  extracted_at         TIMESTAMP
) USING DELTA;

-- COMMAND ----------

-- One row per retrieval-ready chunk -- built from silver_document_extracts
-- by src/gold/chunking_pipeline.py. Grain and header content vary by
-- file_type (see that script and docs/DESIGN.md): pptx chunks by slide
-- (group_key); pdf/docx chunk by section span, walking real elements
-- only and starting a new chunk at every real title/section_header,
-- since a page is pagination, not a semantic boundary for those
-- formats (confirmed live against real multi-page documents); xlsx/xls
-- chunk by sheet; plain text is a single group for the whole file.
-- Deliberately NO resolved_acl_group or any baked-in permission column
-- -- the access model this platform uses resolves live, at query time
-- (see the Access/Governance section of docs/DESIGN.md); this table
-- only carries directory_scope/source_path so that resolution can
-- happen downstream. Full delete-then-insert per doc_id on every
-- rebuild, same reasoning as silver_document_extracts -- chunk
-- membership isn't a stable key across a re-parse.
-- delta.enableChangeDataFeed = true set at creation, not added later:
-- Databricks Vector Search's Delta Sync Index requires CDF on its
-- source table, and this is the table that index will eventually read
-- from. Setting it now costs nothing and avoids an ALTER TABLE
-- migration once embedding/retrieval actually gets built.
CREATE TABLE IF NOT EXISTS gold_document_chunks (
  chunk_id         STRING,
  doc_id           STRING,
  source_path      STRING,
  file_name        STRING,
  file_type        STRING,
  directory_scope  STRING,
  meta_department  STRING,
  meta_region      STRING,
  meta_product     STRING,
  content_hash     STRING,
  location_label   STRING,
  title            STRING,
  section_header   STRING,
  part_index       INT,
  part_count       INT,
  chunk_text       STRING,
  token_count_est  INT,
  created_at       TIMESTAMP
) USING DELTA
TBLPROPERTIES (delta.enableChangeDataFeed = true);

-- COMMAND ----------

-- One row per (chunk_id, embedding_model) -- kept as its OWN table,
-- not columns bolted onto gold_document_chunks, specifically so a
-- future embedding-model migration re-embeds existing chunk_text
-- without re-storing or reprocessing it (blue-green, not dual-write --
-- see docs/DESIGN.md). Metadata needed for citation/filtering
-- (source_path, directory_scope, meta_*) is denormalized onto this
-- table rather than requiring a join, because Databricks Vector
-- Search's Delta Sync Index reads from exactly ONE source Delta table
-- -- whatever columns need to be filterable or returnable at query
-- time have to live here. embedding_vector is PRECOMPUTED (via
-- ai_query against embedding_model, in embedding_pipeline.py), not
-- computed by Vector Search itself, so the index is configured to read
-- this column directly rather than re-embedding chunk_text on its own.
-- delta.enableChangeDataFeed = true for the same reason
-- gold_document_chunks has it: this is the table the Delta Sync Index
-- actually reads from.
CREATE TABLE IF NOT EXISTS gold_embeddings (
  chunk_id          STRING,
  doc_id            STRING,
  source_path       STRING,
  file_name         STRING,
  file_type         STRING,
  directory_scope   STRING,
  meta_department   STRING,
  meta_region       STRING,
  meta_product      STRING,
  content_hash      STRING,
  location_label    STRING,
  title             STRING,
  section_header    STRING,
  chunk_text        STRING,
  embedding_model   STRING,
  embedding_vector  ARRAY<FLOAT>,
  embedded_at       TIMESTAMP
) USING DELTA
TBLPROPERTIES (delta.enableChangeDataFeed = true);

-- COMMAND ----------

-- Tracks, per incremental pipeline stage, the exact source-side
-- timestamp value each doc_id was last considered against -- NOT a
-- global MAX watermark. Fixes a real bug (caught on review): comparing
-- a source timestamp against a target-side MAX(processing_timestamp)
-- silently drops not-yet-processed candidates if a run commits some
-- batches and crashes before the rest, since the surviving batch's
-- processing timestamp can exceed other, still-pending candidates'
-- source timestamps (normally set well before any processing run even
-- starts). Comparing each doc_id against its OWN last-recorded value
-- instead is immune to that -- one batch's entry can never affect
-- another doc_id's candidacy.
--
-- Only needed by stages whose output is SPARSE (a doc_id can
-- legitimately produce zero rows: silver_document_extracts,
-- gold_document_chunks, gold_embeddings) -- parsing_pipeline.py doesn't
-- use this table at all, since silver_documents already gets a row for
-- every candidate regardless of outcome (success, failure, skip,
-- delete) and already carries its own ingestion_timestamp to compare
-- against directly.
CREATE TABLE IF NOT EXISTS pipeline_watermarks (
  stage             STRING,
  doc_id            STRING,
  source_timestamp  TIMESTAMP,
  checked_at        TIMESTAMP
) USING DELTA;

-- COMMAND ----------

-- Access governance: platform owns this table's existence and schema;
-- the governance team owns its rows (which groups map to which
-- volume/directory/file scope). Never written by bronze or silver code.
CREATE TABLE IF NOT EXISTS access_scope_mapping (
  scope_type    STRING,
  scope_value   STRING,
  label_type    STRING,
  mapped_groups ARRAY<STRING>,
  updated_at    TIMESTAMP
) USING DELTA;
