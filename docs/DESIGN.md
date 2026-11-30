# Enterprise RAG Platform on Databricks — Design

## Status, read this first

This doc originally described a Lakeflow-Declarative-Pipelines, Azure/ADLS,
resolved-ACL-in-gold design. Building bronze and silver against a real
workspace surfaced enough structural problems with that design that large
parts of it were replaced, not just implemented. This revision reflects
**what's actually built and verified**, not the original plan. Status per
layer:

- **Bronze: built, verified against a real workspace.** Plain Delta table +
  Databricks Job, not Lakeflow. See "Why Lakeflow was abandoned" below.
- **Silver (parsing + extraction): built, verified against a real
  workspace**, including live tests of `ai_parse_document`'s actual
  output schema and its real rejections (xlsx, plain text), and a
  second stage, `silver_document_extracts`, that shreds a successful
  parse into retrieval-ready elements.
- **Gold chunking: built, verified against real multi-slide pptx and
  real multi-page pdf documents.** `gold_document_chunks` exists, with
  file_type-selected grain (slide for pptx, section-span for pdf/docx,
  sheet for xlsx), token-budget-aware splitting, and header
  re-injection. Embedding is NOT built — no `ai_query` call exists
  anywhere yet, and this table holds plain text only. See "Gold Layer"
  below for the built/not-built split within that section specifically.
- **Access/governance model: redesigned, not yet implemented.** No
  retrieval layer exists yet to apply it. The model below (labels +
  live resolution) replaces the original `resolved_acl_group`-baked-into-
  gold design entirely. Already honored by what IS built: the real
  `gold_document_chunks` schema carries `directory_scope`/`source_path`
  only, no resolved permission column — the contradiction this bullet
  used to warn about is resolved for chunking, not just flagged.
- **Retrieval, Evaluation, Cost Governance: unchanged from the original
  design, not built, not reconciled against gold's actual shape.** Treat
  everything from "Embedding — original plan, not built" (inside the
  Gold Layer section) and everything from "Retrieval and Serving" onward
  as the original aspirational plan, not verified reality.

---

## Why Lakeflow Declarative Pipelines was abandoned

Both bronze and silver were originally built on Lakeflow Declarative
Pipelines (`dlt.table`, `dlt.apply_changes`, streaming tables). Three
separate, confirmed-empirically structural restrictions made it the wrong
tool for a design that isn't actually exotic (SCD2 history, deletion
tombstones, a current-state projection):

1. **Self-reference is rejected outright.** A table cannot read its own
   prior committed state from within its own definition —
   `REFERENCE_DLT_DATASET_OUTSIDE_QUERY_DEFINITION`, and this applies to
   *any* reference (not just `dlt.read`, a plain module-level
   `spark.table()` call hits it too). This blocked a "skip re-extraction
   for already-seen content" optimization entirely while on Lakeflow.
2. **A streaming read breaks the instant its source does a non-append
   update.** Bronze's own SCD2 merge constantly closes out superseded
   rows — a real, expected operation, not an edge case — and Structured
   Streaming's Delta source rejects that outright
   (`DELTA_SOURCE_TABLE_IGNORE_CHANGES`). Change Data Feed was tried as a
   fix; it worked, but added a checkpoint, a `delta.enableChangeDataFeed`
   requirement, and a checkpoint-to-table-identity coupling that broke
   twice during ordinary schema iteration
   (`DIFFERENT_DELTA_TABLE_READ_BY_STREAMING_SOURCE` — dropping and
   recreating a table invalidates every checkpoint that ever read it).
3. **`apply_changes` requires a streaming source.** Once bronze's read was
   switched to batch to avoid problem 2, `apply_changes` itself rejected
   it the other way.

The actual fix for all three: stop using Lakeflow's managed mechanisms and
write the merge logic directly. Auto Loader (still genuinely useful — see
below) feeds a `foreachBatch` sink that runs an explicit `MERGE INTO`
against a plain Delta table. No self-reference rule, no streaming-source
restriction, no apply_changes, because none of those Lakeflow concepts are
in play anymore — just ordinary Spark and Delta, which gives full control
in exchange for writing the merge SQL by hand instead of delegating it.

**What this did NOT turn out to require giving up:** Auto Loader is still
the ingestion mechanism in bronze (efficient incremental file discovery
has no good batch alternative at scale) — only the *managed pipeline
wrapper* around it was dropped, not Auto Loader itself.

---

## Prerequisites (actual, not assumed)

The original design assumed Azure/ADLS Gen2 throughout. The real workspace
this was built against turned out to be **AWS-backed** (confirmed via
`metastores summary` returning `"cloud": "aws"`), and uses Databricks'
newer **Default Storage** model, not a classic external-location/ADLS
setup. Concretely, what was actually provisioned:

- A Unity Catalog **catalog**, created through the UI specifically — the
  REST API/SQL path for catalog creation fails without an explicit storage
  root under Default Storage (confirmed empirically); this is a one-time,
  UI-only step, not part of any repeatable deploy.
- A **schema** and a **managed volume** for source files (not an external
  volume over ADLS/S3 — created via `databricks volumes create ... MANAGED`,
  no separate storage credential or external location needed).
- A second **managed volume**, `pipeline_checkpoints`, reserved for Auto
  Loader's checkpoint only — never nested inside the source volume. (Only
  bronze's ingestion stream has a checkpoint; silver has none — see below.)
- A SQL warehouse, used only to run the DDL bootstrap notebook and for ad
  hoc verification queries — not required by either pipeline task itself.
- Databricks CLI, authenticated with a profile for the target workspace.

Azure AI Document Intelligence (used by one of the two silver extraction
engines) still needs its own Azure resource and a `platform-document-
intelligence` secret scope if it's ever activated — see "Extraction
engines" below. That secret scope does not exist in the workspace this was
verified against; Document Intelligence is a documented TODO, explicitly
out of scope for now, not implemented-but-broken.

---

## Bronze Layer

### What it is now

A Databricks Job task (`src/bronze/volume_to_bronze_ingestion.py`), not a
Lakeflow pipeline. Auto Loader (`cloudFiles`, `binaryFile` format) reads
the source volume incrementally and feeds a `foreachBatch` sink that calls
`apply_scd2()` (`src/bronze/utils/scd2.py`) — a hand-written MERGE using
the standard "merge_key" technique: each incoming row is staged up to
twice (once to close an existing current row if a strictly newer version
exists, once with a merge_key that can never match anything, forcing an
insert for the new current row), so one atomic MERGE does both actions
together.

**Directory listing, not file-notification mode.** The original design
mandated file-notification mode for cost efficiency at scale. That needs
cloud-side event infrastructure (SQS+S3 on AWS; Event Grid on Azure) that
was deliberately out of scope for this build — directory listing was
accepted as the simpler, working alternative. This is a real, named
scaling limitation, not solved here: directory listing cost grows with
total file count, not just new arrivals. Revisit if ingestion volume
(currently sized around 28K files) grows enough to matter.

**Checkpoint:** `pipeline_checkpoints/bronze_ingest`, a managed volume
path, never shared with any other pipeline.

### `doc_id` and file-type detection

`doc_id = sha256(source_path)` is computed once, in bronze, and carried
through unchanged everywhere downstream — `source_path`, not `file_name`,
because two different files in different folders can share a file name.

File type is identified by a **path-extension regex**, not content
signature/magic bytes as the original design specified. This is a
deliberate reversal: the volume is a governed layer where only legitimate
files are expected to land, so the simplicity of extension-based detection
was judged worth the (accepted) risk that an extension could theoretically
lie. Detection can never fail regardless of how corrupt a file's actual
bytes are, since it's pure string matching, never a parse attempt.
Supported types today: `pdf`, `txt` → `text`, `docx`, `pptx`, `xlsx`,
`xls`. **`.ppt` (legacy PowerPoint) is not yet recognized** — confirmed
live that `ai_parse_document` accepts it fine; adding it is a known,
small follow-up (a regex entry plus a `parsing.yml` default), not yet
done.

A team can restrict bronze's own capture to a subset of these types via
`src/bronze/config/ingestion_scope.yml` (`allowed_file_types`, null =
capture everything, the default). This is a different concern from
extraction support: it's "does this team even want this type in their
corpus," independent of whether any engine could handle it.

### Bronze table schema (`bronze_documents`)

```
doc_id                   string    -- sha256(source_path)
content                  binary
source_path              string
file_name                string
file_size                bigint
file_modification_time   timestamp
ingestion_timestamp      timestamp
content_hash             string    -- sha256(content)
file_type                string
in_scope                 boolean   -- recognized type AND (no allow-list, or type is in it)
is_deleted               boolean
valid_from               timestamp
valid_to                 timestamp -- NULL = current version of this path
```

No `is_current` boolean — it was in an earlier revision of this table and
was removed. It always moved in lockstep with `valid_to IS NULL` (every
place one was set, so was the other), which just means it was redundant,
not a safety net. `valid_to IS NULL` is the single source of truth for
"current" everywhere in the code.

**Full history retained, by design** — a path's prior versions are never
deleted, only closed out (`valid_to` set). "Every file, every type, full
content, unconditionally captured" from the original design still holds;
it's just implemented via explicit SCD2 now instead of Lakeflow's managed
streaming-table semantics.

### Deletion handling

Auto Loader cannot see a file disappear — a confirmed, structural
limitation of the tool (the original design's reasoning here was correct
and is unchanged), not something file-notification mode would fix either.
A separate script, `src/bronze/reconcile_deletions.py` (run as its own Job
task, after `bronze_ingest`), lists the volume's current files (with
`recursiveFileLookup=true` — **a real bug existed here**: without that
option, every file in a subdirectory looked deleted to this script, since
it never listed them in the first place; confirmed via an actual false
positive during testing) and diffs against bronze's currently-active
paths, writing a record per detected deletion to `bronze_deletion_audit`
(append-only — **a hard requirement**: this script never writes to
`bronze_documents` directly, and the audit table itself must never be
updated or deleted in place once anything streams from it, confirmed by
breaking a stream with a manual cleanup `DELETE` during testing).

A deletion is modeled as **just another version event**, not a special
"close without replacing" operation (Lakeflow's `apply_as_deletes` was
tried and rejected for exactly this reason: it closes the old row without
inserting a replacement, so nothing anywhere ends up with `is_deleted =
true` actually set for downstream consumers to see). Concretely: a
tombstone row (`is_deleted = true`, null content) flows through the exact
same `apply_scd2()` call as a real capture, becoming the new current
version for that path. This also means a deletion for a path bronze's own
history shows no evidence of ever being alive is a real, meaningful
distinction silver uses (see below) — not a hypothetical.

### Oversized files — a hard Spark ceiling, not a config knob

**Real bug, caught against the actual organization's corpus, not a
hypothetical**: Auto Loader's `cloudFiles.format = "binaryFile"`
materializes a file's full bytes into one `Array[Byte]`-backed `content`
column value. That has a hard ~2GB ceiling (`Int.MAX_VALUE` array
elements) regardless of cluster size, and the real corpus has files
above it — confirmed live, the ingestion job failed on one. Worse: bronze
had zero size-based scoping before this fix, so it unconditionally tried
to read bytes for every in-scope file by *type*, with no size check at
all — silver's own `max_file_size_mb` guardrail (below) only ever ran
*after* bronze had already (attempted to) capture the bytes, far too
late for anything near or above 2GB.

Checked against the actual production volume before deciding a
threshold, not guessed: of 25,792 real files, 25,285 (≈98%) are under
100MB and 507 (≈2%) are over it — which is also silver's existing
`max_file_size_mb` cutoff for skipping parsing, so bronze capturing
bytes beyond that was already dead weight regardless of the 2GB issue.
`ingestion_scope.yml` gained its own `max_capture_size_mb` (default
100MB) for this reason: same number today, but a deliberately separate
knob from silver's, since "can we safely store these bytes" and "is it
worth parsing them" are different questions that happen to share an
answer right now.

**Classification happens on `length`** (file-listing metadata, always
available without opening the file), strictly before `content` is
selected anywhere in either downstream branch — Spark's column pruning
then guarantees bytes are never read for a row that only flows into the
oversized branch, regardless of how large the real file is.
`oversized_meta` additionally `.drop("content")`s immediately, before
even an `.isEmpty()` check, rather than relying on exactly when Catalyst
notices the column is unused — this is the one invariant the whole fix
depends on, so it isn't left to inference.

Oversized files aren't silently dropped — that would lose visibility
into a governed volume accumulating files this pipeline can't handle at
all. They get a row in a new table, **`bronze_oversized_files`**
(SCD2, same `apply_scd2` merge logic as `bronze_documents`, no
`content`/`content_hash` — there are no bytes to hash, and
`(source_path, file_size, file_modification_time)` is already a
sufficient fingerprint for sequencing):

```
doc_id                   string    -- sha256(source_path)
source_path              string
file_name                string
file_type                string
file_size                bigint
file_modification_time   timestamp
detected_at               timestamp
in_scope                 boolean
valid_from                timestamp
valid_to                  timestamp -- NULL = still currently oversized
```

**Auto-pickup on rectification, with no manual intervention** — this was
the actual requirement, not just "don't crash": when a file is
replaced at the same path with something under the threshold, Auto
Loader (`allowOverwrites = true`, unchanged) re-emits it like any other
overwrite. The *same* `_process_captures_batch` run that captures it
normally into `bronze_documents` also calls `close_resolved_rows` (a new
sibling to `apply_scd2` in `utils/scd2.py` — update-only, no insert
branch, since the resolved row's data already went into the other table
this run) against `bronze_oversized_files` for that doc_id, closing the
stale open row. No separate job, no backfill script, no operator action
— the next scheduled run just does it.

**Scope decision, deliberate**: the reverse transition (a previously
small file grows past the threshold) writes the new oversized row but
does *not* close the existing `bronze_documents` row — it's left as the
last successfully captured snapshot, stale but not fabricated-deleted.
Closing it would need a `tombstone`-shaped "exists but uncapturable"
state bronze doesn't have today; the asymmetry is intentional, not an
oversight, and `bronze_oversized_files` is the authority on current
oversized status either way. Deletion is handled too, directly in
`reconcile_deletions.py` — a file deleted while still oversized closes
its `bronze_oversized_files` row via the same `close_resolved_rows`,
with no audit-table round trip (there's no content in that row to
preserve the way a real bronze_documents tombstone needs one).

Verified live against the real workspace, not just read for logic: a
~101MB test file dropped into an isolated subfolder of the real volume
landed in `bronze_oversized_files` with `content` absent from
`bronze_documents` entirely; overwriting it with a small file and
re-running closed the oversized row and produced a normal
`bronze_documents` row with real content captured — the exact
rectification cycle this was built for.

### Bronze DDL

Lives in `notebooks/00_create_tables.sql` — a single idempotent SQL
notebook (`CREATE TABLE IF NOT EXISTS` throughout), run as the first task
in the orchestrating job every run. Catalog/schema/volume creation is
deliberately NOT in this notebook (see Prerequisites) — it's a one-time
manual step, not part of the repeatable bootstrap.

---

## Silver Layer

Two pipelines now, not one — "parsing" and "extraction" are deliberately
different words for different stages, not interchangeable:

- **Parsing** (`src/silver/parsing_pipeline.py`): bronze → `silver_documents`.
  Runs one of three engines against raw file content to get `full_text`/
  `sections`/`raw_parsed_data` out of it.
- **Extraction** (`src/silver/document_extracts_pipeline.py`):
  `silver_documents` → `silver_document_extracts`. Shreds a successful
  parse's output into retrieval-ready elements. Reads ONLY
  `silver_documents` — never bronze, never calls an engine.

Splitting these into two words (and two job tasks) only happened once
the second stage actually got built — see `silver_document_extracts`
below for why that split matters, not just for naming tidiness.

### What parsing is now

`src/silver/parsing_pipeline.py`, a Databricks Job task. Reads bronze
as a **plain batch query** — not a streaming read, and not Change Data
Feed either, despite CDF having solved the non-append-update problem
correctly. Once off Lakeflow, CDF turned out to be unnecessary
complexity of its own: silver has unrestricted read access to both
tables as a plain script, so a per-`doc_id` comparison against a column
we already have gives the same "only what's new" result without a
checkpoint, without `enableChangeDataFeed`, and without the
checkpoint-to-table-identity coupling that caused real problems in
bronze. No checkpoint volume path exists for silver at all now.
Candidate selection is **not** a global `MAX(parsed_at)` watermark
inequality (an earlier version of this pipeline worked that way, and it
had a real bug — see `pipeline_watermarks` below) — see that section for
the actual per-`doc_id` mechanism and why it replaced the simpler-looking
global watermark.

**Naming note**: every "extraction"-named column/table was renamed to
"parse" (`extraction_status` → `parse_status`, `extraction_method_used`
→ `parsing_method_used`, `extracted_at` → `parsed_at`,
`silver_extraction_failures` → `silver_parse_failures`) — "parsing" is
the more accurate term for what these three engines actually do, and
the rename was applied everywhere at once rather than left half-migrated.
This was later carried further, once `silver_document_extracts` existed
and "extraction" became a real, different concept: the orchestrator file
and its config were renamed too (`extraction_pipeline.py` →
`parsing_pipeline.py`, `extraction.yml` → `parsing.yml`,
`extraction_config.py` → `parsing_config.py`), along with the three
engine modules (`extraction_ai_parse_document.py` →
`parsing_ai_parse_document.py`, `custom_extraction.py` →
`custom_parsing.py` — including the method-name string itself,
`"custom_extraction"` → `"custom_parsing"`, wherever it's configured or
stored — `extraction_document_intelligence.py` →
`parsing_document_intelligence.py`) and their shared dataclasses
(`ExtractionResult`/`ExtractionSection` → `ParsingResult`/`ParsingSection`).
`azure_document_intelligence` keeps its name — it never contained
"extraction" to begin with.

### Batching and oversized-file guardrails

Two guardrails exist from the start, not added after a real 28K-file run
exposed a problem — both driven by `src/silver/config/parsing.yml`,
not CLI args, since they're per-team tuning, not pipeline wiring:

- **`batch_size` (default 200)**: candidate `doc_id`s for a run are
  collected to the driver (just the key, not content — cheap even at
  28K+ rows) and chunked into groups of this size; each chunk is
  re-read from bronze with full content and processed (and merged into
  silver) independently. Memory stays flat regardless of how many rows
  the watermark picks up in one run — an initial full-volume backfill
  runs as ~140 sequential batches within one job run, not one
  dataframe operation holding every new file's bytes at once.
- **`max_file_size_mb` (default 100)**: a file above this size never
  reaches any extraction engine — zero parsing cost. It's written
  straight to `silver_documents` with `parse_status = "SKIPPED_MAX_SIZE"`.
  Verified live (a 105MB dummy PDF correctly skipped, zero engine calls).
  The watermark alone would never look at it again once its `parsed_at`
  is set — intentional until an operator raises `max_file_size_mb`, at
  which point it must become eligible again on the next run regardless
  of watermark. That reconsideration is a second, always-run candidate
  query (bronze rows currently marked `SKIPPED_MAX_SIZE` in silver whose
  *current* `file_size` fits the *current* threshold), not a special
  case triggered by detecting a config change.

### `pipeline_watermarks` — per-doc_id candidate tracking, replacing a global watermark that was silently unsafe

**A real bug, caught on review, not hypothetical.** Every incremental
stage originally compared a *source*-side timestamp against a
*target*-side `MAX(processing_timestamp)` watermark — e.g.
`bronze.ingestion_timestamp > MAX(silver.parsed_at)`. That only works if
a run is all-or-nothing. It isn't: candidates are chunked into
`batch_size` groups and each batch commits independently. If a run
commits some batches and then crashes before the rest, the retry's
watermark reflects "whenever the surviving batch happened to be
processed" — a wall-clock value that can be *newer* than other,
still-unprocessed candidates' source timestamps (which were normally set
well before the run even started). Those candidates then silently fail
the `>` comparison forever, not just on the next run — they look
indistinguishable from "already done."

**The fix**: compare each `doc_id` against its own previously-recorded
source timestamp, never a cross-`doc_id` global `MAX`. One `doc_id`'s
batch can then never affect another `doc_id`'s candidacy, crash or no
crash.

- **Parsing stage needs no new table.** `silver_documents` already gets
  a row for every candidate regardless of outcome (success, failure,
  skip, delete) and already carries its own `ingestion_timestamp`.
  Candidates are found via a left join — `bronze` rows where either no
  `silver_documents` row exists yet for that `doc_id`, or bronze's
  current `ingestion_timestamp` exceeds silver's own recorded one.
- **Extraction and chunking stages are sparse** — a `doc_id` can
  legitimately produce zero rows (parse failed, or deleted) — so there's
  nowhere on `silver_document_extracts`/`gold_document_chunks` themselves
  to record "I checked this and correctly found nothing." These two
  share a new table instead:
  ```
  pipeline_watermarks (
    stage             string    -- "silver_document_extracts" | "gold_document_chunks"
    doc_id            string
    source_timestamp  timestamp -- the silver_documents.parsed_at value this doc_id was last checked against
    checked_at        timestamp
  )
  ```
  Upserted after **every** batch, for **every** `doc_id` in it —
  regardless of whether that batch produced any content rows. Candidates
  are a left join against this table filtered to the relevant `stage`:
  no entry, or `silver_documents.parsed_at` newer than the recorded
  `source_timestamp`.

**Verified live, not just reasoned about** — this is the exact
failure mode the old design was vulnerable to, deliberately reproduced:
1. Ran the full pipeline to a clean baseline (`pipeline_watermarks` got
   exactly one entry per `doc_id` per stage, confirmed by count matching
   `silver_documents` exactly).
2. Re-ran with no changes — confirmed `checked_at` had a single distinct
   value across all rows per stage, i.e. nothing was touched (correct
   steady state, no wasted reprocessing).
3. Manually corrupted one real `doc_id`'s `pipeline_watermarks` entries
   to `source_timestamp = 2030-01-01` — simulating exactly what a
   crash-mid-batch could produce under the old design (one doc's
   recorded timestamp far ahead of reality).
4. Made a genuine content change to a **different** real document and
   re-ran the pipeline.
5. Confirmed the changed document was correctly detected and
   reprocessed through both stages (fresh `source_timestamp`/`checked_at`
   in both), while the corrupted entry sat completely untouched and had
   zero effect on the other document's candidacy. Under the old
   global-`MAX` design, that corrupted entry would have become the
   watermark for the *entire table* and silently blocked every other
   document from ever being reselected again.

### Deletion suppression

A deletion event for a `doc_id` silver has never recorded as alive is
dropped before being written — there's nothing to clean up if nothing was
ever known to exist. This is answered from **bronze's full history**
(a plain batch read of the whole table, not just new rows — bronze is a
different pipeline's table from silver's perspective, so this was never
restricted even on Lakeflow). Concretely: if the only sighting bronze ever
has for a path is a tombstone (e.g., because bronze's own history was
reset by a full-refresh-equivalent before the file was ever captured
alive), silver correctly produces no row for it at all, rather than a
spurious "deleted" entry for something it never had.

### Parsing engines — three, not a library per file type

The original design used `pymupdf`/`python-docx`/`openpyxl` per file
type. That's gone, replaced by three engines, chosen per team/path via
`src/silver/config/parsing.yml`'s existing two-tier default/override
shape (unchanged mechanism from the original design — only the method
*names* changed):

- **`ai_parse_document`** (Databricks-native, the default for
  `pdf`/`docx`/`pptx`). Verified live against the real workspace,
  including its actual output schema (a `VARIANT`, with
  `document.elements[]` and `error_status`) and two confirmed rejections:
  plain text ("Unsupported file format: unknown") and xlsx ("Unsupported
  file format: xlsx"). It's a **SQL function, not a Python library** — it
  cannot be called from inside a per-row UDF the way the other two can;
  it's applied as a DataFrame-level SQL expression
  (`src/silver/utils/parsing_ai_parse_document.py`) to its own row
  subset, with the dataframe split by resolved method before any engine
  runs.
- **`azure_document_intelligence`** (Azure-native, the team-configurable
  alternative for the same file types — a regulatory/compliance
  requirement in some regions, a parsing-quality preference in
  others; this is the "end teams have flexibility" requirement, expressed
  through the same override mechanism already built for path-prefix
  parsing rules). **Currently a documented TODO, not exercised** — no
  credentials exist in the verified workspace, explicitly out of scope
  for now.
- **`custom_parsing`** (`src/silver/utils/custom_parsing.py`) — a
  narrow, explicit exception, scoped only to `xlsx`/`xls`/`text`: the
  formats neither native service covers at all (confirmed for
  `ai_parse_document`; believed but unverified for Document
  Intelligence, which is a layout/OCR service, not a spreadsheet parser).
  This is not a fallback for when the native engines fail on something
  they're supposed to handle — it's a fixed set they were never going to
  support. **A real pre-existing gap was fixed while building this**:
  `.xls` (legacy binary Excel) was named as supported since bronze's
  file-type detection was designed, but never actually implemented —
  `openpyxl` only handles `.xlsx`. Added via `xlrd`.

**Speaker notes are a separate concern from all three engines above —
confirmed live, not assumed.** A test `.pptx` with a populated speaker
note was run through `ai_parse_document`: the note was completely
absent from the output, which only contained the slide's rendered
`title`/`text` elements. `ai_parse_document` is a vision/layout model
over rendered slide canvas; speaker notes live in a separate OOXML part
it never touches, regardless of which engine handles the slide body.
**Agreed, not yet implemented**: a `python-pptx`-based notes extractor
runs *alongside* whichever engine is chosen for the slide body (not
instead of it, and not as a fourth engine choice in `parsing.yml` —
every `.pptx`/`.ppt` file needs both). Also flagged, not yet decided:
speaker notes are presenter-only commentary, sometimes explicitly not
meant for whoever the slide was shown to, and the platform has no
sub-document ACL granularity — indexing a note with the same visibility
as the slide body it annotates is a conscious decision to make, not a
default to fall into.

### Cross-run parsing reuse

New content is checked against silver's own prior **successful** parses
by `content_hash` before any engine runs — a rename or a full path move
produces the same hash, so both are covered, not a narrower "filename
changed" special case. This is the optimization Lakeflow's
self-reference restriction blocked entirely; off that framework, it's a
plain batch read of `silver_documents` plus an anti-join. Deliberately
excludes prior **failures** from being reused — a transient failure (an
API timeout, say) must still get a fresh attempt on the next run, not be
stuck forever; only "no successful parse exists yet" triggers a real
engine call. Where more than one success exists for the same hash
(re-parsed under a different engine over time), the most recent wins —
`raw_parsed_data` is carried forward with it, not nulled out, since a
reused parse is the same `ai_parse_document` output as before.

### Silver table schema (`silver_documents`)

```
doc_id                   string
source_path              string
file_name                string
file_type                string
content_hash             string
is_deleted               boolean
directory_scope          string    -- see Access model below
meta_department          string    -- see Access model below
meta_region               string
meta_product              string
parsing_method_used       string
parse_status               string   -- granular, NOT collapsed: "success" | "corrupt" | "empty" | "no_extraction_rule_matched" | "SKIPPED_MAX_SIZE" (see note)
full_text                  string
sections                   array<struct<heading: string, text: string, position: int>>
raw_parsed_data             variant  -- ai_parse_document's full response, verbatim; NULL for the two UDF engines
file_modification_time      timestamp
ingestion_timestamp         timestamp
parsed_at                    timestamp  -- also the watermark column
```

Current state only, one row per `doc_id` — no history here (bronze already
keeps that). No `error_message` column — see failures table below.

**Correction to an earlier version of this doc**: `parse_status` is NOT
collapsed to a binary success/failed on this table — the code writes the
full granular value (`success`/`corrupt`/`empty`/`no_extraction_rule_
matched`/`SKIPPED_MAX_SIZE`) directly into `silver_documents.parse_status`
every time. An earlier version of this section claimed otherwise (that
granular detail only survived in the failures table because this column
collapsed it) — that was wrong, not just imprecisely worded; verified
against the actual pipeline code, not assumed. The real, correct
distinction between this column and `silver_parse_failures` below is
**current-state vs. history**, not granular-vs-collapsed: this column
always shows the *latest* outcome for a `doc_id`; the failures table is
append-only and keeps every past non-success outcome even after a later
run supersedes it.

**`raw_parsed_data` preserves `ai_parse_document`'s full `VARIANT`
response verbatim.** It's a paid, per-document call; preserving the raw
structure means `full_text`/`sections` — and, properly,
`silver_document_extracts` below — can be derived later without
re-paying for parsing. NULL for `azure_document_intelligence` and
`custom_parsing`, which never produce a `VARIANT` at all; NULL for
`SKIPPED_MAX_SIZE` and skipped (deleted/out-of-scope) rows, which never
reach an engine.

**`full_text`/`sections` are kept on this table only until
`silver_document_extracts` fully takes over — not a permanent part of
the schema, and now that the extracts table exists (below), this is
closer than it was.** They're still needed today: for `custom_parsing`
and `azure_document_intelligence` there's no raw blob equivalent to
`raw_parsed_data`, so these columns remain the *only* captured output
for those engines, and nothing downstream reads from
`silver_document_extracts` yet (no chunking/gold layer exists). For
`ai_parse_document` rows they're already redundant with
`raw_parsed_data` (same information, pre-interpreted by the
known-flawed uniform-`content` logic below) — `silver_document_extracts`
is the correct replacement. Drop these two columns from
`silver_documents` once a real consumer reads from
`silver_document_extracts` instead, not before.

### Parse failures (`silver_parse_failures`)

Append-only — a real history of parse attempts, which
`silver_documents` can't provide on its own since it's current-state-only
(a file that fails, then fails differently, then succeeds would otherwise
leave no trace of the failures). Holds the **granular** reason
(`empty`/`corrupt`/`no_extraction_rule_matched`), since the three modes
need genuinely different responses: `corrupt` means the file itself is
bad (nothing to do); `empty` means it ran clean but found no text
(possibly needs OCR escalation); `no_extraction_rule_matched` means a
config gap (someone needs to add a mapping). `SKIPPED_MAX_SIZE` rows ARE
also written here, despite not being a parse failure — the table's real
job is preserving history that current-state-only `silver_documents`
can't, and that applies to "this file was skipped for size" exactly as
much as to a real failure: without a row here, the fact that a file was
ever skipped is silently lost the moment it's later reconsidered (file
shrinks, or `max_file_size_mb` is raised) and reprocessed. Schema:

```
doc_id                 string
source_path            string
file_name              string
parsing_method_used     string
parse_status             string   -- the granular reason
error_message            string
parsed_at                 timestamp
```

### Chart/figure extraction quality — investigated live against 8 real chart decks, drove the extraction design below

`ai_parse_document`'s output includes element `type`s beyond plain text:
`title`, `text`, `section_header`, `page_footer`, `table`, `figure`.
`parsing_ai_parse_document.py` still concatenates every element's
`content` uniformly into `full_text` and ignores `description` entirely
— deliberately unchanged; that per-shape handling now lives in
`silver_document_extracts` instead (below), not duplicated here.

**Live investigation against 8 real chart-heavy `.pptx` files** (pie,
line, bar, thermometer, world-map, and four doughnut variants) found
`figure.content` taking **four distinct shapes**, not the two originally
assumed:

1. **Structured JSON** (`{"title":..., "values": {Series: {Category:
   value}}}`) — native embedded charts (pie, line, bar, thermometer-as-
   bars, grouped-bar). Clean, reliably parseable.
2. **Empty string** — purely decorative shapes with nothing to extract
   (arrows, icons). `description` is the only useful signal.
3. **Loose plain text, not JSON** (e.g. `"65% 76% 87% 43% 55%"`,
   `"60%\n50%"`) — real but unstructured.
4. **Literal `"..."`** — a handful of low-confidence (0.3–0.5) decorative
   elements where the engine returns a placeholder rather than empty or
   real content — a distinct failure shape from both empty and
   image-OCR garbage.

Confidence correlates with reliability (the `"..."`/garbage cases cluster
low, clean JSON/empty-with-good-description cases sit at 0.9+) — stored
per-element on `silver_document_extracts.confidence`, not yet acted on
beyond that.

**Some chart-like values never get wrapped in a `figure` at all** — one
doughnut template decomposed entirely into scattered `section_header`/
`text` elements with bare percentage strings, no `figure` element
anywhere. A rule that only looks at `figure` elements for "chart data"
would miss this; slide-grain grouping (below) is what recovers it —
plain `text` elements land in the same `group_key` as the figure they're
actually describing, even with no `figure` wrapper linking them
structurally.

**`page_footer` is NOT noise to drop** — reversed from an earlier,
wrong assumption. The 8 test files happened to carry template boilerplate
in their footers, but in real decks a footer is often genuine, low-
cardinality context (document title, classification) that should be
**attached to every chunk built from that page, not concatenated into
body text as prose and not dropped**. `silver_document_extracts.element_role`
operationalizes this: `page_footer` elements get `"page_context"`, not
`"body"` — a different role, not a different content type whoever reads
this table has to rediscover on their own.

### `silver_document_extracts` — implemented

One row per **element**, not per document, shredded from
`silver_documents`' already-parsed output. `src/silver/document_extracts_pipeline.py`
(a separate job task, `depends_on: silver_process`) +
`src/silver/utils/document_extracts.py` (the shredding/classification
logic itself). Reads ONLY `silver_documents` — never bronze, never
calls a parsing engine — which is the entire point of having preserved
`raw_parsed_data`: this step can be rewritten and rerun anytime the
rules below improve, without re-paying for `ai_parse_document`.

```
extract_id           string    -- doc_id || '_' || element_id, surrogate key
doc_id               string    -- FK to silver_documents
content_hash         string
parsing_method_used  string    -- denormalized, avoids a join on every read
group_key            string    -- the natural grouping/chunking unit: ai_parse_document's
                                --   page_id as a string (pdf/docx/pptx), sheet name
                                --   (custom_parsing xlsx/xls), NULL otherwise. Generic
                                --   across engines by design, not pptx/pdf-specific.
element_id           int       -- id WITHIN THIS PARSE ONLY -- NOT stable across
                                --   re-parses, never a merge key (see below). NULL for a
                                --   row synthesized by sticky-header carry-forward (below)
                                --   -- the signal it wasn't reported by ai_parse_document.
position             int       -- reading-order position within group_key. -1 for a
                                --   carry-forward row (sorts first within its group).
element_type         string    -- "title"|"text"|"section_header"|"page_footer"|
                                --   "page_header"|"page_number"|"table"|"figure"
                                --   (ai_parse_document); "row" (custom_parsing);
                                --   "page_text" (azure_document_intelligence)
element_role         string    -- "body" | "page_context" (title, section_header,
                                --   page_footer, page_header, page_number -> page_context;
                                --   speaker notes will too, once that extractor exists)
raw_content          string    -- verbatim `content`, unmodified
description          string    -- verbatim `description`, NULL where not applicable
confidence           double    -- NULL for engines that don't report one
content_shape        string    -- "text" | "structured_json" | "empty" | "plain_text" |
                                --   "placeholder_ellipsis"
semantic_text        string    -- the derived, retrieval-ready text for THIS element
extracted_at         timestamp -- deliberately NOT "parsed_at" -- a different pipeline stage
```

**`content_shape`/`semantic_text` are a per-element judgment call, not
cross-element assembly** — deciding how to represent one element
faithfully stays silver's job (same category as choosing which engine
to run); deciding how elements *group into a retrieval chunk* (slide
assembly, attaching `page_context` rows to every chunk from that slide)
is explicitly NOT done here — that's for whichever layer builds
chunking/gold, reading this table. The rules themselves, from the
investigation above: non-`figure` elements are always `"text"` with
`semantic_text = raw_content` (no shape ambiguity was ever observed
outside `figure`); `figure` with empty/`"..."` content uses `description`
alone; `figure` starting with `{` is `"structured_json"` — `description`
plus a flattened rendering of the parsed values (`_flatten_structured_json`
in `document_extracts.py`, a small deterministic Python transform, same
category of Python use as `custom_parsing`'s spreadsheet reads — not an
engine call); anything else is `"plain_text"` — `description` and
`raw_content` concatenated.

**`element_role` and sticky-header carry-forward — researched against
production practice, not invented.** `element_role` buckets
`element_type` into `"page_context"` (`title`, `section_header`,
`page_footer`, `page_header`, `page_number`, `signature`) and `"body"`
(everything else, `footnote` included — confirmed real content, just
rendered smaller, not marginalia). The marginalia set is unambiguous:
`page_number` alone was 117 of ~440 sampled elements — more common
per-slide than real body text — and embedding running boilerplate like
that is pure noise, a false-keyword-match risk, not signal. `signature`
was confirmed live against real multi-page pdf offer letters (a
signature block/line, not substantive content). `title`/`section_header`
are different from the marginalia set: they're real content, just not
chunkable on their own — a standalone `"Quarterly Revenue Review"` row
with nothing else is a useless chunk, and worse, severs the title from
the content it labels.

The fix, confirmed against production practice (Unstructured.io's
`chunk_by_title`, which closes a chunk only at the *next* title, not at
every slide boundary; a production `attach_headings` pattern that
carries the latest heading across pages lacking one) over the
alternative of resetting at every slide boundary: a slide/group missing
its own `title`/`section_header` gets **one additional row**, carrying
the nearest *preceding* one's text forward (by `position`, within the
same `doc_id`) — **not a new column**. `element_id IS NULL` is the
signal a row is synthesized this way rather than reported by
`ai_parse_document` — every genuine element has a real id; nothing
`_carry_forward_headers` fabricates does. Verified live on a real
18-slide deck: slide 4 (no title of its own) correctly inherited
"Customer Growth" from slide 3; slides 7–10 all correctly inherited
"Technology Investments" from slide 6; every real title stayed
correctly attached to its own slide. 46 `title` rows and 45
`section_header` rows were synthesized this way across the current
test corpus.

This keeps gold's job stateless **for pptx specifically**: read one
`group_key` (slide), its title/section_header row (if any has appeared
anywhere earlier in the document) is already sitting right there, real
or carried — no cross-slide lookup needed.

**pdf/docx need a genuinely different chunking unit, confirmed live
against real multi-page documents, not assumed from pptx's behavior.**
A page is pagination, not a semantic boundary. Verified on a real
9-page offer letter: page `"1"` alone carries five distinct real
`section_header`s ("PLACE OF POSTING", "PERFORMANCE OF DUTIES",
"COMPENSATION", "REWARDING RESULTS PLAN", "TERMINATION OF EMPLOYMENT")
— chunking by page would merge five distinct legal clauses into one
chunk. In the other direction: "TERMINATION OF EMPLOYMENT" starts on
page 1 and page 2 has no section header of its own at all — its content
is still part of that same clause, continuing across the page boundary.
Both directions of the problem are real, not hypothetical. Also
confirmed: `title` is page-local for pdf too, not document-level (one
real multi-page resume had three separate `title` elements, one per
page) — same behavior as pptx's per-slide title, handled correctly by
the same carry-forward logic either way.

The consequence for gold: pdf/docx chunking must walk the **real**
elements only (`element_id IS NOT NULL`), in `position` order, starting
a new chunk at every real `title`/`section_header` regardless of which
`group_key` it falls in — the carry-forward *rows* (synthesized,
`element_id IS NULL`) aren't wrong, they're just answering a different
question (page-level lookup) than this algorithm needs (section-level
grouping), so gold's pdf path ignores them rather than reading them.
Chunking strategy is therefore selected by `file_type` (from
`silver_documents`, joined in), not by `group_key` or
`parsing_method_used` — `ai_parse_document` alone covers both pptx
(slide-grain) and pdf/docx (section-grain), so neither of those columns
can distinguish the two on its own.

Only `ai_parse_document`-sourced rows participate in any of this —
`custom_parsing`/`azure_document_intelligence` never produce a
`title`/`section_header`-typed element at all, so `shred_sections` has
no equivalent logic and nothing needs to special-case around it.

**Incrementality** — candidates are `silver_documents` rows with
`parsed_at > watermark` (watermark = `MAX(extracted_at)` in
`silver_document_extracts`), **deliberately NOT filtered to
`parse_status == "success"` at the candidate-selection stage** — that
filter applies later, at the insert decision only. The reason: this
query answers "which `doc_id`s changed state since last run," not
"which succeeded." A `doc_id` that goes success → failed (same path
re-parsed, now corrupt) or success → deleted needs its now-stale
extract rows from the earlier successful parse removed — and because
`silver_documents` is current-state-only (SCD1), that transition is
only visible by comparing timestamps, never by filtering on the
*current* status. Narrowing the candidate query to `success` only would
mean such a `doc_id` is never selected again, and its now-wrong rows
would never be cleaned up. So, per candidate `doc_id`: delete its
existing extract rows unconditionally, first; then insert a fresh set
only if `parse_status == "success"` (checked here, not above) — one
condition, not an "or" with `is_deleted = false`, since a deleted or
out-of-scope row never has `parse_status = "success"` in the first
place (`parsing_pipeline.py` sets it to `NULL` for those).

**Why delete-then-insert, never a `MERGE`**: `element_id` is assigned
per-parse by `ai_parse_document` and is NOT a stable key across a
re-parse of a new file version — a keyed `MERGE` would orphan rows when
an element count shrinks between versions. Same `batch_size`-driven
chunking as `parsing_pipeline.py` (reusing `config/parsing.yml`'s
setting, since it's a generic per-run memory guardrail, not
engine-specific).

**Shredding per engine**: `ai_parse_document` rows use native
`posexplode()` over `raw_parsed_data:document:elements` (SQL-native
VARIANT shredding, not a Python loop) — a wider `TRY_CAST` than
`parsing_ai_parse_document.py`'s own, since this one also needs
`description` and `bbox[].page_id` (for `group_key`), both ignored by
that module. `custom_parsing`/`azure_document_intelligence` rows shred
the already-structured `sections` array instead — one row per section,
`content_shape` always `"text"` (deterministic spreadsheet/OCR read, no
shape ambiguity).

**Verified live**: schema, renames, and the batching/delete-then-insert
mechanics were exercised against the real workspace (see commit
history). **NOT yet verified**: `group_key` for `pdf`/`docx` via
`bbox[].page_id` — every empirical sample so far has been `.pptx`;
real multi-page/multi-element `.pdf` and `.docx` files are still
pending (deferred by choice, not an oversight — to be added and tested
before trusting that logic for those formats specifically).

Do not build on top of `silver_document_extracts` (chunking/gold) without
re-reading this section for the latest status.

---

## Access / Governance model — redesigned, not yet implemented

The original design baked a single `resolved_acl_group` value into gold
at index-build time, resolved once via a join against a bronze-tag
mapping table. That model has a structural flaw that only surfaces when a
*policy* changes after documents are already indexed: because nothing
ever re-visits an already-written row, a permission tightened after the
fact would never propagate to already-indexed content — not a lag that
eventually catches up, a permanent gap, since nothing downstream reacts to
a mapping-table edit on its own. The replacement model:

### Never store a resolved permission — only stable identity

Documents carry a **stable label**, never a resolved group:
`access_data_classification` was considered and explicitly rejected in
favor of not storing a classification value on the document at all;
instead, the stable identity carried per document/chunk is just
**scope** — `source_path` (file-level) and `directory_scope` (first path
segment under the volume root, computed properly — not the earlier,
buggy "immediate parent folder" approach, which breaks for anything
nested more than one level deep or sitting at the volume root).

### Resolution happens live, at query time, never baked in

A separate, governance-owned table, `access_scope_mapping`
(`scope_type` ∈ `volume`/`directory`/`file`, `scope_value`, `label_type`,
`mapped_groups`, `updated_at`) maps a scope to the groups currently
allowed to see it. **The platform owns this table's existence and
schema; governance owns its rows — it is never written by bronze or
silver code.** At retrieval time (not yet built), for a given chunk: check
for a `file`-scoped row matching `source_path` first (most specific),
then a `directory`-scoped row matching `directory_scope`, then fall back
to a `volume`-scoped default — same most-specific-wins cascade already
used by `resolve_parsing_method()`, reused rather than reinvented.
Whichever row matches, run `is_account_group_member(group)` for each
group in `mapped_groups`, **live, as the actual requesting user via
on-behalf-of-user (OBO) execution** — not a cached value. This is the
only way a policy change (tightening or loosening access) takes effect
for every document instantly, old and new alike, with zero backfill.

On-behalf-of-user execution is still the mechanism (unchanged from the
original design's own conclusion) — but it now gates WHICH GROUPS TO
CHECK via the live mapping table, not a pre-resolved value. **A real,
load-bearing precondition**: `is_account_group_member()`/`current_user()`
only reflect the actual end user if the query genuinely executes under
that person's identity (Model Serving with OBO authorization, a
Databricks App running as the viewer, a Genie space) — a shared service
principal that merely *knows* the user's name as a string does not
satisfy this, and would silently check the wrong identity's group
membership with no obvious error.

### Three-tier hierarchy, chosen deliberately

Volume → directory → file, chosen over volume-only after explicit
discussion: volume-only is simpler and matches this platform's existing
per-team-volume tenancy boundary, but can't express "this one file (or
this one subfolder) needs tighter/looser access than the rest of the
team's data" — which is a real, named requirement, not hypothetical.
Chunk-level access was explicitly considered and rejected: no identified
use case needs showing part of a file to one audience and withholding
another part from the same audience within this platform's scope.

### Metadata vs. access — two different label types, two different mechanisms

A second kind of label exists — `meta_department`/`meta_region`/
`meta_product` (`src/metadata/config/source_metadata.yml`) — manual,
per-team constants used purely to narrow retrieval relevance. These are
NOT security-relevant and deliberately do NOT go through
`access_scope_mapping`/live group resolution at all: applying the heavier
mechanism to a plain facet would be unnecessary overhead for no real
benefit, and conflating the two risks a dangerous mistake (a security
label being treated as if it were just a relevance filter, or vice
versa). Kept structurally separate for exactly that reason.

---

*** Everything from here down ("Gold Layer" onward) is the ORIGINAL
design, UNCHANGED since before bronze/silver were rebuilt, NOT
reconciled against anything above, and NOT verified against a real
workspace. Read it as "the plan as it stood before this revision,"
not as current fact — in particular, gold's schema still describes
`resolved_acl_group` as a stored column, which directly contradicts the
Access/Governance model above and must be resolved (almost certainly:
drop it, carry `directory_scope`/`source_path` forward instead, same as
silver) before gold is actually built. ***

---

## Gold Layer

Split into two concerns, only the first of which is built: **chunking**
(`silver_document_extracts` + `silver_documents` → `gold_document_chunks`,
built and verified against real documents) and **embedding** (chunks →
vectors → a Vector Search index, not built at all yet — no `ai_query`
embedding call exists anywhere in this codebase, and `gold_document_chunks`
holds plain text only). Keep that distinction in mind reading this section —
everything about embedding models, vector index schema, and blue-green
migration below is still the **original, un-reconciled plan**, not verified
reality; only the chunking part has actually been built.

### Chunking — built and verified against real documents

`src/gold/chunking_pipeline.py` (a Databricks Job task, `depends_on:
silver_document_extracts`) + `src/gold/utils/chunking.py` (the actual
grouping/packing logic). Reads only `silver_document_extracts` and
`silver_documents` — never bronze, never calls a parsing or embedding
engine, same "pure reshape, cheap to rebuild" property as the extraction
stage before it.

**Chunk grain is selected by `file_type`, not by `group_key` or
`parsing_method_used`** — `ai_parse_document` alone covers both pptx and
pdf/docx, and neither of those two columns can tell them apart on its own:

- **pptx/ppt**: one chunk-candidate per `group_key` (slide). `"body"`-role
  rows (ordered by `position`) form the content; the slide's `title`/
  `section_header` row — real or carried-forward, both valid here, since
  carry-forward exists specifically to make every slide's header available
  without a cross-slide lookup — becomes the header.
- **pdf/docx**: a page is pagination, not a semantic boundary — confirmed
  live against real multi-page documents (see Silver Layer above). Chunk
  boundaries are found by walking **real** elements only (`element_id IS
  NOT NULL` — carry-forward rows are skipped; they answer "what's this
  page's header," not "where do sections start") in `position` order,
  starting a new chunk-candidate at every real `title`/`section_header`
  regardless of which `group_key` it falls in. **Verified on a real
  9-page offer letter**: "TERMINATION OF EMPLOYMENT" correctly spans pages
  1 through 3 as one logical unit (split into 4 sub-chunks purely by token
  budget, each carrying the same header) — exactly the behavior that
  justified not chunking pdf/docx by page in the first place.
- **xlsx/xls**: one chunk-candidate per `group_key` (sheet name). No
  title/section_header concept exists for this engine.
- **everything else (plain text)**: a single chunk-candidate for the whole
  document — `custom_parsing`'s text handler produces exactly one section,
  so there's nothing to group by.

**Token budget**: a heuristic (`len(text) // 4`, the standard English
characters-per-token rule of thumb), not a real tokenizer — deliberately.
An exact-match tokenizer for the target embedding model
(`databricks-gte-large-en`) needs that model's specific vocab/config files,
normally fetched from the HuggingFace Hub at runtime: a network dependency
on serverless compute with its own egress controls, the same class of
reachability risk already flagged and left unresolved for Azure Document
Intelligence. `max_chunk_chars` (`src/gold/config/chunking.yml`, default
1600 — ~80% of gte-large-en's real 512-token limit, leaving margin for the
estimate's error) is budgeted for `chunk_text` as a whole (header + body),
not body alone. Revisit with a real tokenizer only if actual truncation or
rejection from the embedding endpoint is observed in practice, not
speculatively — verified live so far: no chunk in the current corpus
exceeds the budget (max observed 400 of a 410-token target).

**Splitting, when a chunk-candidate is oversized**: body elements are
packed greedily in `position` order until the next one would exceed the
budget, never splitting *inside* one element's `semantic_text` — a table
is never cut mid-row. Each resulting sub-chunk (`part_index`/`part_count`)
gets the full header re-injected, verified identical across every part of
a real 7-way split. The one edge case needing a second-level fallback: if
a *single* element's `semantic_text` alone exceeds the budget (confirmed
live — a figure's OCR description was degenerate, repeated text with no
paragraph breaks at all), it's split on paragraph boundaries first, and
only hard-sliced at a raw character boundary as a last resort when even
one paragraph is still too long. That hard-slice path was actually
exercised live, not just theoretical, on that real degenerate case.

**Header format**, consistent across every chunk and every sub-chunk of a
split (fixed labeled lines, always present even when empty — deliberately
borrowed from `ai_prep_search`'s pattern without taking on its beta
dependency, see project history):
```
Document: {file_name}
Location: {location_label}
Title: {title or empty}
Section: {section_header or empty}
---
{body text}
```
`location_label` adapts per file_type: `"Slide 3"` (pptx), `"Page 4"` or
`"Page 1-3"` for a section spanning multiple pages (pdf/docx), `"Sheet:
Q3 Data"` (xlsx), empty (plain text).

**Known, accepted characteristic, not solved**: a pdf/docx with several
real section headers in rapid succession and little/no body between them
(confirmed live — "Appendix 1", "Appendix 2", "Appendix 3" back-to-back
on one page of the real offer letter) produces several small, header-only
chunks. Harmless (a query matching that header text still finds it) but
not optimal — merging tiny adjacent sections is a possible future
refinement, not built.

**Incrementality**: candidates are found via `pipeline_watermarks`
(`stage = "gold_document_chunks"`), comparing each `doc_id` against its
own previously-recorded `silver_documents.parsed_at` value — **not** a
global `MAX` watermark, and **not** sourced from
`silver_document_extracts.extracted_at`, despite extracts being what gold
actually reads to build chunks. Two bugs, caught on review, fixed
together since they're the same root cause one layer apart — see
`pipeline_watermarks` under Silver Layer above for the full mechanics and
live verification; same fix, applied here one hop downstream. Full
delete-then-insert per `doc_id`, never a `MERGE` — chunk membership isn't
a stable key across a re-parse any more than `element_id` is. Same
`batch_size`-driven chunking as every earlier stage
(`src/gold/config/chunking.yml` — gold's own config, not reused from
silver's `parsing.yml`, same pattern as every layer having its own).

**Implementation note**: the actual grouping/packing (`utils/chunking.py`)
runs via `groupBy("doc_id").applyInPandas(...)`, not a driver-side Python
loop — chunk assembly is inherently a sequential, stateful walk (pack
elements, decide boundaries), not expressible as plain Spark column
expressions, but still needs to parallelize across however many documents
are in a batch rather than serialize through the driver.

### Gold table schema (`gold_document_chunks`)

```
chunk_id         string    -- doc_id + group_index + slug(location_label) + part_index
doc_id           string
source_path      string    -- carried forward, avoids a join for citation
file_name        string
file_type        string
directory_scope  string    -- see Access model below -- NOT a resolved permission
meta_department  string
meta_region      string
meta_product     string
content_hash     string
location_label   string    -- "Slide 3" | "Page 1-3" | "Sheet: Q3 Data" | ""
title            string    -- nullable
section_header   string    -- nullable
part_index       int
part_count       int
chunk_text       string    -- the embeddable payload: header + body
token_count_est  int       -- heuristic, not a real tokenizer count
created_at       timestamp -- also the watermark column
```

Deliberately **no `resolved_acl_group`** or any baked-in permission
column — the original design's gold schema had one, and it directly
contradicted the redesigned access model (labels + live resolution, see
below). This table only carries `directory_scope`/`source_path` so that
resolution can happen downstream, at query time, never baked in here.

**`delta.enableChangeDataFeed = true` set at creation**, not added later
— Databricks Vector Search's Delta Sync Index requires CDF on its source
table. Setting it now (and via `ALTER TABLE` on the already-existing live
table, confirmed live) costs nothing and avoided a migration once
embedding actually got built, below.

**`chunk_id` collision — a real bug, caught only by actually building and
syncing the Vector Search index, not by reviewing the code.** The
original `chunk_id` (`doc_id + slug(location_label) + part_index`)
assumed `location_label` was unique per chunk-candidate group within a
document. It isn't: multiple distinct section-groups commonly share one
label — confirmed live on a real resume, where 14 *different* sections
(Contact, Summary, multiple roles, Education, Skills) all landed on
`"Page 0"` and all got `part_index = 0` (each is its own single-part
chunk), producing 14 rows under the identical `chunk_id`. Silent at the
Delta table level (plain `INSERT`, no uniqueness constraint) — only
surfaced because Vector Search's Delta Sync Index treats `chunk_id` as a
true primary key and deduplicates on it: a 246-row table indexed only
179 rows, discovered by comparing `indexed_row_count` against the
source table's own count, not from an error message. Fixed by adding
the group's own position in its document's group list
(`group_index`) as an explicit disambiguating component — `location_label`
stays for readability, `group_index` is what actually guarantees
uniqueness regardless of label collisions. `gold_document_chunks` and
`gold_embeddings` were both fully rebuilt (dropped and reprocessed from
`silver_document_extracts`/`silver_documents` — both fully derived,
nothing lost) after the fix; both now show `count(*) = count(distinct
chunk_id)`, confirmed live.

### Embedding — built and verified against the real workspace

`src/gold/embedding_pipeline.py` (a Databricks Job task, `depends_on:
gold_chunking`) + `src/gold/config/embedding.yml`. Reads only
`gold_document_chunks` + `silver_documents` — never bronze, never a
parsing engine.

`gold_embeddings` is kept as its **own table**, not columns added to
`gold_document_chunks` — specifically so a future embedding-model
migration re-embeds existing `chunk_text` without re-storing or
reprocessing it (blue-green, not dual-write, below). Metadata needed
for citation/filtering (`source_path`, `directory_scope`, `meta_*`) is
denormalized onto it rather than requiring a join, because Databricks
Vector Search's Delta Sync Index reads from exactly **one** source Delta
table — whatever needs to be filterable or returnable at query time has
to live there. `delta.enableChangeDataFeed = true` set at creation, for
the same reason.

Candidate selection follows the identical `pipeline_watermarks` pattern
as the extraction and chunking stages (`stage = "gold_embeddings"`,
compared per `doc_id` against `silver_documents.parsed_at`, never a
global `MAX`) — this stage is exactly as sparse as those two (a `doc_id`
with no success, or deleted, produces zero chunks and therefore zero
embeddings).

**`ai_query` is a SQL function** (same category as `ai_parse_document`/
`ai_extract`), applied at the DataFrame level via `F.expr`, not from
inside a Python UDF. Verified live before writing any code, not assumed:
`databricks-gte-large-en` is a `READY` Foundation Model API serving
endpoint in the real workspace (confirmed via `databricks serving-
endpoints list`, task `llm/v1/embeddings`, pay-per-token), and
`ai_query('databricks-gte-large-en', text)` returns `ARRAY<DOUBLE>`
directly — cast to `ARRAY<FLOAT>` on write, the conventional precision
for a vector search embedding column. Confirmed live end to end: 246/246
chunks embedded, 1024-dimension vectors (matches `gte-large-en`),
correct `embedding_model` value on every row.

`embedding_model` lives in its own config
(`src/gold/config/embedding.yml`), **not** a bundle variable baked in at
deploy time — a model change only needs a rerun, not a redeploy.
Changing it is still a **migration**, not a config edit (below): two
different embedding models produce vectors in incomparable spaces.

### Vector Search — endpoint and index created, confirmed live

A `STANDARD` Vector Search endpoint (`c360-rag-search`) and a
`DELTA_SYNC` index (`customer360_catlg.stravito.gold_embeddings_index`,
`index_subtype = HYBRID` — vector + keyword, Databricks' default for
this configuration, not explicitly requested but consistent with this
platform's own stated preference for hybrid retrieval) reading from
`gold_embeddings`, `chunk_id` as primary key, `embedding_vector` as the
**precomputed** embedding column (dimension 1024) — the index does not
re-embed `chunk_text` itself. `pipeline_type: TRIGGERED`, matching this
platform's batch-oriented job, not continuous sync: a sync has to be
triggered explicitly (`databricks vector-search-indexes sync-index`)
after a pipeline run that changes `gold_embeddings`, it does not happen
automatically on every write.

**No existing Vector Search endpoint in the workspace was reused** — the
only one found (`claim-clearance-search`) was confirmed unrelated to
this project (different naming, different purpose) before creating a
new one. Creating a Vector Search endpoint is real, **ongoing**
infrastructure cost (the endpoint runs continuously once created),
distinct from the embedding calls themselves (pay-per-token, bounded) —
flagged and confirmed with the user before provisioning it, not done
silently.

### Embedding model selection

```yaml
# Embedding model is a per-pipeline-deployment setting, not a per-document
# override -- a single gold pipeline produces exactly one index, and an
# index can only hold vectors from one model. A team needing more than
# one embedding model deploys more than one gold pipeline, each with its
# own value here, each producing its own separate index.
embedding:
  model: "gte-large-en"
```

**Critical property, not shared with extraction/chunking**: two different
embedding models produce vectors in incomparable spaces. Changing a team's
model is a **migration**, not a config edit — it requires either a full
re-embedding backfill or a parallel index cutover, and should go through the
same reviewed deployment path as any production change.

**Key rationale, still to be validated against the real chunking output above:**

- **Only truly active chunks belong in the embedded table — no soft-delete
  flag.** When a chunk becomes orphaned, it must be a genuine `DELETE`, not
  a flag. **Databricks Vector Search's Delta Sync Index automatically
  propagates deletes from its source Delta table into the live index** —
  the actual, native mechanism for "vector database cleanup," widely
  regarded as one of the hardest parts of running a RAG system. A
  lingering soft-deleted row would still be a live, searchable vector in
  the index — the exact problem this design is meant to prevent. This
  already works in gold's favor today: `chunking_pipeline.py`'s
  delete-then-rebuild means `gold_document_chunks` itself never carries a
  stale row either.
- **Vector index config is thin by design**: only `chunk_id` (primary key)
  and an `embedding_vector` column (not yet added) need declaring; every
  other gold column becomes automatically available as filterable/
  returnable metadata for free.
- **Index scoping is per-team, not a preference — it's forced.** A vector
  index has one fixed dimensionality tied to one embedding model.
- **Embedding-model migration = blue-green, not dual-write.** A single
  table can't hold two models' vectors for one `chunk_id`. Migration means
  standing up a second gold table + index, re-running embedding only
  (`gold_document_chunks`' chunk text is reused untouched — zero
  re-extraction, zero re-chunking), validating, then cutting over.

---

## Retrieval and Serving

**Naming note:** Databricks Vector Search has been renamed **AI Search** in
current documentation — same product, referenced as AI Search from here on.

### Access enforcement at query time — SEE WARNING ABOVE

The original text here described filtering on a stored `resolved_acl_group`
column. Replace with: the agent/serving layer resolves, live, which
`access_scope_mapping` rows apply to each candidate chunk's
`source_path`/`directory_scope` (most-specific-wins), checks
`is_account_group_member()` for the current OBO-authenticated user against
each candidate's mapped groups, and builds the AI Search filter from the
resulting allowed-scope-value list — never from a value stored in the
index itself. See the Access/Governance section above for the full
mechanism; it was designed in enough detail to implement directly once
gold/retrieval work begins.

### A concrete operational risk, worth an explicit guard

**The query-time embedding must be generated by the exact same model recorded
in gold's `embedding_model` column.** A mismatch doesn't error — it silently
returns poor results, since vectors are being compared in incorrect,
mismatched spaces. The serving layer should read `embedding_model` from the
target index's own metadata and refuse to proceed if the configured
query-embedding model doesn't match, rather than trusting convention to keep
them aligned.

### Retrieval quality — dense vs. sparse vs. hybrid

**Hybrid search is the platform default, not pure dense.** Dense (embedding
similarity) is what everything above assumes, and it's genuinely good at
matching meaning across different wording. But it has a real, known failure
mode for exactly the kind of content this platform holds: a specific policy
ID, a regulation number, an acronym. Semantic similarity can miss an exact
match on something like "POL-2024-117," since embedding space clusters by
meaning, not precise tokens, and two distinct IDs can sit close together in
that space. Sparse (keyword-based, e.g. BM25) catches exact-term matches
dense retrieval can blur past. AI Search supports hybrid natively via
`query_type`, combining both in one call.

This connects directly to the still-open chart/figure problem above: a
chart's raw data values are exactly the kind of content dense retrieval
alone would serve poorly — a user searching for a specific number needs
sparse/keyword matching against the preserved raw values, not just
semantic similarity against a natural-language caption.

Same two-tier pattern as extraction and chunking: hybrid is the default;
a team can override toward pure dense for content where exact terms
genuinely don't matter (general narrative content).

### `top_k` — two distinct values, easy to conflate

- **Retrieval `top_k`** — how many candidates AI Search pulls initially.
  Wider and cheaper per item (e.g. 20).
- **Final `top_k`** — how many of those actually reach the prompt after
  reranking. Narrower and more expensive per item, since each one costs real
  context tokens (e.g. 5).

A wide-retrieve, narrow-rerank shape is the concrete retrieval-layer version
of a principle already established elsewhere in this design: more retrieved
context is not automatically better — irrelevant candidates compete with
relevant ones for the model's attention rather than just failing to help.

### Reranking

Initial similarity search is fast but comparatively crude, optimized for
speed across a large index. A reranker is a smaller, separate model that
re-scores only the already-narrowed candidate set directly against the
query — more expensive per item, but run against a handful of candidates,
not the whole index. AI Search's built-in reranking is the default rather
than something built in-house.

### Query rewriting

Raw user input is often a poor search query on its own — vague references to
earlier conversation turns, typos, or two questions bundled into one. Query
rewriting is a small LLM call that transforms raw input into a better-formed
search query **before embedding happens** — a real step with real added
latency and cost, not a simplification to skip.

### Retrieval config — keyed by endpoint, not by path or file type

Extraction and chunking are keyed by path-prefix or file type — properties
of the document being ingested. Retrieval has no document at query time,
only a request hitting a serving endpoint, so that key doesn't apply here.
What actually varies is the **use case consuming retrieval**, not the
source content — so overrides are keyed by `endpoint_name` instead.

```yaml
retrieval:
  defaults:
    query_type: hybrid
    retrieval_top_k: 20
    final_top_k: 5
    rerank: true
    query_rewrite: true
  overrides:
    - endpoint_name: "quick-lookup-bot"
      final_top_k: 3
      query_rewrite: false
    - endpoint_name: "deep-research-tool"
      retrieval_top_k: 50
      final_top_k: 10
```

**One index can back more than one serving endpoint.** A team's gold index
doesn't have to map 1:1 to a single application — a fast, narrow-`top_k`
endpoint for a latency-sensitive chat bot and a wider, higher-rerank endpoint
for a research tool can both query the same underlying vectors, since the
index itself doesn't change, only how a given application chooses to search
it. Same two-tier resolution logic as everywhere else.

1. Receive query + calling identity (real user via OBO, or service principal
   for the fallback case).
2. **Query rewrite** — transform raw input into an optimized search query.
3. Embed the rewritten query using the model matching the target index —
   verified per the guard above, not assumed.
4. **Hybrid search** (default), wide retrieval `top_k` (e.g. 20), with
   access enforcement applied per the Access/Governance section above.
5. **Rerank**, trim to final `top_k` (e.g. 5).
6. Return `chunk_text` plus the citation fields deliberately kept in gold —
   `source_path`, `file_name`, `section_heading` — so every answer can cite
   exactly where it came from.

### Where this runs

A **Mosaic AI Model Serving** endpoint wrapping query-embedding, the AI
Search call, reranking, and final generation as one deployed unit — not
logic scattered across an external application, and specifically one
that supports genuine on-behalf-of-user execution (a hard requirement of
the Access/Governance section above, not optional). Instrumented with
**MLflow tracing** on every call, which is also what gives the still-
undesigned evaluation harness something real to run against.

---

## Evaluation and Monitoring

### Golden dataset

```
question               string
expected_answer          string    -- optional; unlocks context_sufficiency and
                                          correctness judges when present
expected_chunk_ids        array<string>   -- optional, for retrieval-specific grading
category                  string
```

**Built via MLflow's Review App**, not invented from scratch. Domain experts
review real production traces (already captured via serving-layer tracing)
and provide feedback — approve, correct, flag. That feedback becomes a
*candidate* golden-set entry, never auto-merged: a required human approval
step promotes it into the actual enforced set.

### Scorers

```yaml
evaluation:
  golden_dataset: "catalog.schema.golden_eval_set"
  scorers:
    default: [chunk_relevance, groundedness, relevance_to_query, safety, guideline_adherence]
    with_ground_truth: [context_sufficiency, correctness]
    custom: []
  thresholds:
    correctness: 0.85
    groundedness: 0.90
    safety: 1.0
```

### The gate — one mechanism, reused everywhere

`mlflow.genai.evaluate()` runs against the golden dataset as a CI/CD step
before any `--target prod` deploy is allowed. Every scorer's aggregate score
is checked against team-configured thresholds; any miss blocks the deploy.

### Production monitoring

Asynchronous, never inline with a live request — a separate, scheduled
batch job reading already-logged traces after the fact. Stratified
sampling (5-10%) plus always-evaluate triggers (thumbs-down, flagged
response, unusually short/long generation). Safety breaches get
near-immediate alerting; correctness/groundedness drift is a trend signal,
not an immediate page.

---

## Cost Governance and Chargeback

### Attribution mechanism

Every serverless resource a team's bundle deploys is tagged with the
team's `usage_policy_id` as part of the shared bundle template itself.
Source of truth: `system.billing.usage`, queryable directly — no custom
cost-tracking system to build.

### Cost visibility at the point of decision

- **Bronze** — unconditional full-content capture is a deliberate
  tradeoff (cheap now, avoids expensive re-fetching later).
- **Silver** — this is now the most cost-relevant layer in the whole
  platform: `ai_parse_document` and Azure Document Intelligence are both
  **paid, per-document calls**, which is exactly why cross-run reuse by
  content_hash and the agreed (not-yet-built) raw-variant-preservation
  both matter directly for cost, not just for correctness — paying once
  per unique piece of content, never paying again to re-derive something
  already extracted, is the actual cost model now, not a nice-to-have.
- **Gold** — embedding generation is the single biggest line-item risk
  during a migration backfill.
- **Retrieval** — query rewriting and reranking are small per-request
  costs, multiplied at production volume.
