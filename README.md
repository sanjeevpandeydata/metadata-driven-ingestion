# Metadata-Driven Ingestion Framework

One ingestion engine for every source table on Azure Databricks. Onboarding a new source is a config entry, not a new notebook — with schema-drift control, watermarks, restartability, and an audit trail built in.

[![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=flat-square&logo=databricks&logoColor=white)](https://www.databricks.com/)
[![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD8?style=flat-square)](https://delta.io/)
[![Python](https://img.shields.io/badge/Python-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)

## The problem

Ingestion code written table by table does not scale. Every new source gets its own notebook, its own copy of the watermark logic, its own idea of what to do when a column appears — and nobody can answer "which tables loaded last night, and which failed?" without opening ten notebooks.

This framework inverts that: the engine is written once, and everything that differs between sources lives in `config/sources.json`. The engine reads the config, dispatches per source type, checks schema against a registry, filters by watermark, merges into Bronze, and logs every run.

## What it proves

- **Config over code** — a new source is a JSON entry. Load type, primary key, watermark column, and schema policy are declared, not coded.
- **Schema drift is a decision, not a surprise** — STRICT sources block unexpected columns and write nothing; EVOLVE sources accept additive columns and register a new schema version. Dropped columns and type changes always block.
- **Exactly-once effect** — the watermark advances only after the data write, so a crash replays rows instead of losing them, and the MERGE on the primary key absorbs the replay without duplicating.
- **Failure isolation** — one source failing is logged and the rest continue; the run raises at the end so the failure is never silent.
- **Restartable** — re-running after a partial failure redoes only what is pending. A single-source retry is a parameter, not a code change.
- **Auditable** — every source run writes one `ingestion_run_log` row, and a reconciliation notebook proves source keys match Bronze rows.

## Architecture

```mermaid
flowchart LR
    CFG[config/sources.json] --> ENG[Ingestion engine<br/>02_ingestion_engine]
    ENG --> READ[Readers<br/>CSV · JSON · JDBC_TABLE · REST_PAYLOAD]
    READ --> SCHEMA[Schema check<br/>vs schema_registry]
    SCHEMA --> WM[Watermark filter<br/>INCREMENTAL only]
    WM --> WRITE[FULL overwrite /<br/>INCREMENTAL MERGE on primary key]
    WRITE --> BRZ[Bronze tables<br/>bronze_customers · bronze_orders<br/>bronze_products · bronze_clickstream]
    ENG --> LOG[ingestion_run_log]
    ENG --> WMT[ingestion_watermark]
    ENG --> REG[schema_registry]
    ENG --> CONF[ingestion_config]
```

| Table | Purpose |
|---|---|
| `ingestion_config` | Metadata registry: one row per source, mirrored from `config/sources.json` on every run. |
| `ingestion_run_log` | One row per source per run — status, rows read/written, watermarks, error. |
| `ingestion_watermark` | Current watermark per incremental source. |
| `schema_registry` | Known schema version per Bronze table, with the column list as JSON. |
| `bronze_customers` / `bronze_orders` / `bronze_products` / `bronze_clickstream` | Landed Bronze targets, one per example source. |

All tables live in catalog `main`, schema `ingestion_framework`. Source files land in the Unity Catalog Volume `main.ingestion_framework.landing`.

## Example sources

| Source | Type | Load | Watermark | Schema policy | Target |
|---|---|---|---|---|---|
| `customers` | CSV | FULL | — | STRICT | `bronze_customers` |
| `orders` | JSON | INCREMENTAL | `updated_at` | EVOLVE | `bronze_orders` |
| `products` | JDBC_TABLE | INCREMENTAL | `modified_ts` | STRICT | `bronze_products` |
| `clickstream` | REST_PAYLOAD | INCREMENTAL | `event_ts` | EVOLVE | `bronze_clickstream` |

JDBC and REST sources are simulated from staged data because no live external system is available here: `products` reads a Delta table standing in for the source database table, and `clickstream` reads staged JSON payloads standing in for API responses. The engine path after the read — schema check, watermark filter, merge, log — is the same one a real connector would feed; only the reader body changes.

## Add a new source in 2 minutes

1. Add one entry to `config/sources.json` — name, type, location, target table, load type, watermark column, primary key, schema policy.
2. Re-run `02_ingestion_engine`. The first load registers the baseline schema version; incremental sources start from the epoch watermark and load full history once.
3. Run `05_audit_reconciliation` to prove the new source's keys match its Bronze table.

No notebook is created, copied, or edited. That is the point of the framework.

## Run order

| Step | Notebook | What it does |
|---|---|---|
| 1 | `notebooks/01_generate_source_data.py` | Generates the deterministic synthetic sources, including a mid-stream new column and replayed rows. |
| 2 | `notebooks/02_ingestion_engine.py` | Ingests every enabled source in config. Set the `config_path` widget to your workspace file path first. |
| 3 | `notebooks/03_schema_drift.py` | Walks the four drift cases against the registry (scratch table, cleaned up after). |
| 4 | `notebooks/04_watermarks_and_restart.py` | Watermark inspection, crash-replay simulation, single-source retry, backfill. Mutating cells are guarded by a `confirm` widget. |
| 5 | `notebooks/05_audit_reconciliation.py` | Source keys vs Bronze rows and run-log checks; raises on any FAIL. |

## Design decisions

- [ADR-001 — Config over code](docs/adr/ADR-001-config-over-code.md): why sources are metadata, not notebooks.
- [ADR-002 — Watermark and idempotent merge](docs/adr/ADR-002-watermark-and-idempotent-merge.md): write first, watermark second, MERGE absorbs replay.
- [ADR-003 — Schema evolution policy](docs/adr/ADR-003-schema-evolution-policy.md): STRICT vs EVOLVE, and what always blocks.
- [ADR-004 — Control tables in Delta](docs/adr/ADR-004-control-tables-in-delta.md): why the framework state lives in Delta tables next to the data.

Full detail: [architecture](docs/architecture.md) · [data dictionary](docs/data_dictionary.md) · [runbook](docs/runbook.md)

## Limits

- The data is synthetic, generated sample data. It is not production data.
- JDBC and REST sources are simulated from staged data, as stated above; no live external system is connected.
- The notebooks were syntax-checked only; they have not been run on Databricks. No production result is claimed. Run them on your own cluster and record the outcome in `results/ingestion_run_template.md`.
- Deletes in a source system are not propagated: Bronze keeps the last landed version. The reconciliation notebook surfaces this as a key-count mismatch rather than hiding it.
- Watermarks assume the watermark column is a reliable, monotonic change timestamp in the source. A source that backdates updates needs a different strategy (for example change data capture).

## Author

Sanjeev Kumar Pandey — [LinkedIn](https://www.linkedin.com/in/sanjeev-pandey-7a45831ba) · [GitHub](https://github.com/sanjeevpandeydata)
