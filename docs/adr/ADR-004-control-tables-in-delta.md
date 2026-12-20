# ADR-004 — Framework state lives in Delta control tables

## Context

The framework has state: source metadata, watermarks, schema versions, and
run history. It could live in files beside the config, in a relational
database, or in Delta tables next to the data it describes.

## Decision

All framework state lives in Delta tables in the same schema as the Bronze
targets: `ingestion_config`, `ingestion_watermark`, `schema_registry`,
and `ingestion_run_log`. The config file remains the source of truth for
what to ingest and is mirrored into `ingestion_config` each run; the other
three tables are written only by the engine.

## Alternatives considered

- **State files in the Volume** (JSON/CSV beside the config): simple, but
  no atomic updates, no concurrent-read safety, and no SQL access for
  operators answering "what failed last night?".
- **An external relational database:** strong consistency, but a second
  system to provision, secure, back up, and keep in sync with the
  lakehouse — for four small tables.
- **Databricks Jobs/workflow state only:** run history exists, but
  watermarks and schema versions are framework semantics, not scheduler
  semantics, and must outlive any one job definition.

## Consequences

Operators query framework state with the same SQL and governance (Unity
Catalog) as the data. Delta gives atomic appends and merges for watermark
updates. The cost: control tables need the same care as data tables —
they are small, but losing `ingestion_watermark` means a full-history
replay (safe, thanks to ADR-002, but not free).
