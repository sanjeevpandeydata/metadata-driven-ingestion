# Architecture — Metadata-Driven Ingestion Framework

## Purpose

Ingest many source tables into Delta Bronze with one engine, where everything
that differs between sources is metadata. The framework owns the parts that
must never differ: schema checking, watermark handling, idempotent writes,
failure isolation, and audit logging.

## Components

| Component | Responsibility |
|---|---|
| `config/sources.json` | Source of truth for what to ingest. One entry per source; adding a source is an entry here. |
| Ingestion engine (`02_ingestion_engine`) | Reads config, dispatches readers, checks schema, filters by watermark, writes Bronze, updates control tables. |
| Readers | One per `source_type`: CSV, JSON, JDBC_TABLE, REST_PAYLOAD. The only place source-specific shape handling lives (for example flattening REST payloads). |
| `ingestion_config` | Registry mirror of the config file, refreshed every run, so the state is queryable in SQL. |
| `ingestion_watermark` | One row per incremental source: how far ingestion has safely progressed. |
| `schema_registry` | Versioned record of each Bronze table's known schema. |
| `ingestion_run_log` | Append-only audit: one row per source per run, success, failure, or skipped. |
| Reconciliation (`05_audit_reconciliation`) | Independent proof that source keys match Bronze rows and the run log is sane. |

All framework tables live in catalog `main`, schema `ingestion_framework`.
Landed files live in the Unity Catalog Volume
`main.ingestion_framework.landing`.

## Engine flow, step by step

For each entry in `config/sources.json`, in order:

1. **Skip check.** Disabled sources, and sources outside the
   `source_filter` parameter, are logged as SKIPPED and not read.
2. **Read.** The reader for the `source_type` produces a DataFrame. A
   string watermark column is cast to timestamp here, so the registry and
   the filter always see one type.
3. **Schema check.** Incoming columns are compared with the latest
   `schema_registry` version for the target table (see Schema drift).
   A violation fails this source before anything is written.
4. **Watermark filter.** INCREMENTAL sources keep only rows with
   `watermark_column` greater than the stored watermark (epoch on first
   run, so the first load is a full history load).
5. **Deduplicate.** One row per primary key, latest by watermark column.
   A batch can contain an update alongside its earlier version, or an exact
   re-delivery; MERGE also rejects multiple source rows matching one target
   row, so this step is required, not cosmetic.
6. **Write.** FULL overwrites the target. INCREMENTAL merges (upsert) on
   the primary key, creating the target on first load.
7. **Register schema.** If the check produced a pending registration
   (baseline or EVOLVE acceptance), it is written now — after the data
   write succeeds, so the registry never claims a schema the table does
   not have.
8. **Advance watermark.** Only after the write succeeds, and only to the
   maximum watermark value actually written.
9. **Log.** One `ingestion_run_log` row with status, counts, watermarks,
   and timing.

A failure at any step is caught per source: the FAILED row is logged with
the error message, remaining sources still run, and the engine raises at
the end naming the failed sources. A green job therefore means every
enabled source loaded; a red job still tells you exactly which ones did not.

## Watermark semantics: at-least-once delivery, exactly-once effect

The ordering of steps 6 and 8 is the core correctness decision:

- Data write first, watermark second. A crash between them leaves the
  watermark behind the data, so the next run replays the overlap.
- The replay is absorbed by the MERGE on primary key: replayed rows update
  themselves to the same values. Bronze does not duplicate.
- The reverse order (watermark first) would lose rows on crash — the one
  failure mode ingestion must never have.

Net effect: delivery is at-least-once, the landed result is exactly-once.
`04_watermarks_and_restart` shows the replay explicitly by rewinding
a watermark and showing the Bronze count does not move.

Assumption, stated plainly: the watermark column must be a reliable,
monotonic change timestamp. Rows updated in the source without advancing
the watermark column will not be re-read. That is a property of the source
contract, and it belongs in the onboarding checklist for every new source.

## Schema drift policy

| Change | STRICT | EVOLVE |
|---|---|---|
| First load (no registry row) | Baseline version 1 registered | Baseline version 1 registered |
| New column | Blocked, nothing written | Accepted; new schema version registered; Delta schema auto-merge on write |
| Dropped column | Blocked | Blocked |
| Type change | Blocked | Blocked |

Rationale: additive columns are usually safe and frequent (the `orders`
source gains `discount_code` mid-stream), so EVOLVE exists for sources
whose upstream adds fields routinely. A dropped column breaks downstream
readers under any policy. A type change is never a silent cast — it needs
an explicit migration decision by a human (see the runbook). STRICT is for
sources with a fixed contract, where any change is a signal to review
before loading, not after.

## Failure isolation and restartability

- **Isolation:** per-source try/except with logging; one bad source cannot
  block the rest of the estate.
- **Restart:** watermarks only move forward past successfully written data,
  so re-running the engine redoes only pending work.
- **Single-source retry:** the `source_filter` parameter. No code change,
  no special notebook.
- **Pause a source:** set `enabled` to `false` in config; it is logged
  SKIPPED until re-enabled.
- **Backfill:** reset the watermark to the start of the window and re-run
  that source; the MERGE makes the replay idempotent. Corrections must
  carry watermark values inside the replayed window to be seen.

## Failure modes

| Failure | What happens | Recovery |
|---|---|---|
| Source file/table missing or unreadable | That source FAILED in the run log; others complete; engine raises at the end | Fix the landing, retry the single source |
| Schema drift under STRICT | Source blocked before any write; error names the columns | Review the upstream change; accept by switching policy or registering manually (runbook) |
| Dropped column / type change | Blocked under both policies | Explicit migration decision; never auto-accepted |
| Crash after write, before watermark update | Next run replays the overlap; MERGE absorbs it | None needed; reconciliation proves counts |
| Duplicate or updated rows in one batch | Deduplicated to latest per primary key before merge | None needed |
| Watermark column not monotonic in source | Updates that do not advance the watermark are missed | Source contract issue; use change data capture for that source instead |
| Source hard-deletes rows | Bronze keeps last landed version; reconciliation key counts diverge and FAIL | Investigate; delete propagation is out of scope and surfaced, not hidden |
| Config entry malformed | Engine fails fast naming the source and missing fields, before ingesting anything | Fix `config/sources.json` |

## Testing approach

- The generated data (`01_generate_source_data`) is deterministic and
  seeded, and it contains the hard cases on purpose: a mid-stream new
  column, later updates to earlier rows, and exact re-deliveries. The first
  engine run is therefore a built-in test the framework must pass.
- `03_schema_drift` asserts each drift case's verdict against a scratch
  registry entry and cleans up after itself.
- `05_audit_reconciliation` is the independent check: distinct source keys
  vs Bronze rows per table, plus run-log sanity, raising on any FAIL.
- Notebooks are syntax-checked. They have not been run on Databricks, and
  no runtime or scale result is claimed anywhere in this repository.

## Limits

- Synthetic generated data only; JDBC and REST sources are simulated from
  staged data (a Delta table and JSON payloads), because no live external
  system is available. Only the reader bodies would change for real
  connectors; credentials for a real JDBC source belong in a secret scope,
  never in config.
- Delete propagation, slowly changing dimensions, and Silver/Gold modelling
  are downstream concerns, deliberately out of scope for an ingestion
  framework. Bronze here is a faithful, current-state landing of each
  source key.
- The engine processes sources sequentially in config order. Parallelism
  across sources is a scheduling concern (one job task per source with
  `source_filter`) rather than an engine change.
