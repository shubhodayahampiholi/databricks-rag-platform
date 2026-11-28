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

-- Silver: current state only, one row per doc_id, with extracted text
-- and the scope/metadata columns retrieval will eventually filter on.
-- No error_message here -- extraction failures go to
-- silver_extraction_failures instead (below), since a sparse column
-- that's only ever populated on failure doesn't belong on the table
-- representing current, usable state.
CREATE TABLE IF NOT EXISTS silver_documents (
  doc_id                  STRING,
  source_path             STRING,
  file_name               STRING,
  file_type               STRING,
  content_hash            STRING,
  is_deleted              BOOLEAN,
  directory_scope         STRING,
  meta_department         STRING,
  meta_region             STRING,
  meta_product            STRING,
  extraction_method_used  STRING,
  extraction_status       STRING,
  full_text               STRING,
  sections                ARRAY<STRUCT<heading: STRING, text: STRING, position: INT>>,
  file_modification_time  TIMESTAMP,
  ingestion_timestamp     TIMESTAMP,
  extracted_at            TIMESTAMP
) USING DELTA;

-- COMMAND ----------

-- Append-only log of extraction attempts that didn't succeed --
-- deliberately separate from silver_documents (which is current-state-
-- only and would otherwise lose this the moment a file is re-attempted
-- or superseded). Every attempt is kept, even repeated failures for
-- the same file across runs -- this is a history, not a snapshot.
CREATE TABLE IF NOT EXISTS silver_extraction_failures (
  doc_id                   STRING,
  source_path              STRING,
  file_name                STRING,
  extraction_method_used   STRING,
  extraction_status        STRING,
  error_message            STRING,
  extraction_attempted_at  TIMESTAMP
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
