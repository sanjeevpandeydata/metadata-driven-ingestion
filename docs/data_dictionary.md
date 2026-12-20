# Data Dictionary — Metadata-Driven Ingestion Framework

Catalog `main`, schema `ingestion_framework` throughout.

## Control tables

### `ingestion_config`

Metadata registry: one row per source, overwritten from
`config/sources.json` on every engine run. The config file is the source of
truth; this table makes it queryable.

| Column | Type | Description |
|---|---|---|
| `source_name` | STRING | Unique source identifier, e.g. `orders`. |
| `source_type` | STRING | `CSV`, `JSON`, `JDBC_TABLE`, or `REST_PAYLOAD`. |
| `source_location` | STRING | Volume path for file/payload sources; fully qualified table name for `JDBC_TABLE`. |
| `target_table` | STRING | Bronze target table name (in this schema). |
| `load_type` | STRING | `FULL` (overwrite) or `INCREMENTAL` (watermark + merge). |
| `watermark_column` | STRING | Change-timestamp column for INCREMENTAL sources; null for FULL. |
| `primary_key` | STRING | Business key used for deduplication and MERGE. |
| `schema_policy` | STRING | `STRICT` or `EVOLVE` (see architecture doc). |
| `enabled` | BOOLEAN | Disabled sources are logged SKIPPED and not read. |
| `updated_at` | TIMESTAMP | When the registry row was last refreshed from config. |

### `ingestion_run_log`

Append-only audit: one row per source per engine run.

| Column | Type | Description |
|---|---|---|
| `run_id` | STRING | Identifier shared by all sources in one engine run. |
| `source_name` | STRING | Source the row describes. |
| `status` | STRING | `SUCCESS`, `FAILED`, or `SKIPPED`. |
| `rows_read` | BIGINT | Rows read from the source after the watermark filter, before deduplication. |
| `rows_written` | BIGINT | Rows presented to the write after deduplication (one per primary key). |
| `watermark_before` | TIMESTAMP | Stored watermark at run start; null for FULL sources. |
| `watermark_after` | TIMESTAMP | Watermark after the run; unchanged on failure or when no new rows landed. |
| `started_at` | TIMESTAMP | Source processing start (UTC). |
| `finished_at` | TIMESTAMP | Source processing end (UTC). |
| `error_message` | STRING | Failure detail for FAILED rows; null otherwise. |

### `ingestion_watermark`

Current ingestion position per incremental source.

| Column | Type | Description |
|---|---|---|
| `source_name` | STRING | Source identifier. |
| `watermark_column` | STRING | Column the watermark tracks. |
| `watermark_value` | TIMESTAMP | Maximum watermark value successfully written. Next run reads strictly greater values. |
| `updated_at` | TIMESTAMP | When the watermark last advanced (or was reset for backfill). |

### `schema_registry`

Versioned record of each Bronze table's known schema.

| Column | Type | Description |
|---|---|---|
| `table_name` | STRING | Bronze target table name. |
| `schema_version` | BIGINT | Starts at 1 on first load; increments on each accepted EVOLVE change. |
| `columns_json` | STRING | JSON object mapping column name to Spark type string, e.g. `{"order_id": "string"}`. |
| `effective_from` | TIMESTAMP | When this version was registered (after the write that introduced it succeeded). |

## Bronze target tables

### `bronze_customers` (CSV, FULL, STRICT)

| Column | Type | Description |
|---|---|---|
| `customer_id` | STRING | Primary key. |
| `full_name` | STRING | Customer name. |
| `email` | STRING | Email address (generated, example domain). |
| `city` | STRING | City. |
| `tier` | STRING | `BRONZE`, `SILVER`, or `GOLD`. |
| `created_at` | TIMESTAMP | Record creation time in the source. |

### `bronze_orders` (JSON, INCREMENTAL on `updated_at`, EVOLVE)

| Column | Type | Description |
|---|---|---|
| `order_id` | STRING | Primary key. |
| `customer_id` | STRING | Ordering customer. |
| `order_date` | STRING | Order date (ISO date string as landed). |
| `total_amount` | DOUBLE | Order total. |
| `status` | STRING | `PLACED`, `SHIPPED`, `DELIVERED`, or `CANCELLED`. |
| `updated_at` | TIMESTAMP | Watermark column: last change time in the source. |
| `discount_code` | STRING | Added mid-stream; the schema-evolution example. Null where not applicable. |

### `bronze_products` (JDBC_TABLE simulated, INCREMENTAL on `modified_ts`, STRICT)

| Column | Type | Description |
|---|---|---|
| `product_id` | STRING | Primary key. |
| `product_name` | STRING | Product name. |
| `category` | STRING | Product category. |
| `unit_price` | DOUBLE | Unit price. |
| `modified_ts` | TIMESTAMP | Watermark column: last modification time in the source. |

The simulated source table is `src_products`, with the same columns.

### `bronze_clickstream` (REST_PAYLOAD simulated, INCREMENTAL on `event_ts`, EVOLVE)

| Column | Type | Description |
|---|---|---|
| `event_id` | STRING | Primary key. |
| `user_id` | STRING | Acting user. |
| `event_type` | STRING | `page_view`, `click`, `add_to_cart`, `purchase`, or `search`. |
| `event_ts` | TIMESTAMP | Watermark column: event time. |
| `page_url` | STRING | Flattened from the payload's nested `properties` struct. |
| `device` | STRING | Flattened from `properties`: `mobile`, `desktop`, or `tablet`. |

## Config schema: `config/sources.json`

A JSON list; one object per source. Every field is required.

| Field | Type | Description |
|---|---|---|
| `source_name` | string | Unique identifier; used in logs, watermarks, and the `source_filter` parameter. |
| `source_type` | string | `CSV`, `JSON`, `JDBC_TABLE`, or `REST_PAYLOAD` — selects the reader. |
| `source_location` | string | Volume path (file/payload sources) or fully qualified table name (`JDBC_TABLE`). Never contains credentials. |
| `target_table` | string | Bronze table to write, in `main.ingestion_framework`. |
| `load_type` | string | `FULL` overwrites the target each run; `INCREMENTAL` filters by watermark and merges. |
| `watermark_column` | string or null | Monotonic change-timestamp column; required for INCREMENTAL, null for FULL. |
| `primary_key` | string | Business key for deduplication and MERGE. Must be unique per source row version. |
| `schema_policy` | string | `STRICT` blocks any schema change; `EVOLVE` accepts additive columns. Dropped columns and type changes block under both. |
| `enabled` | boolean | `false` pauses the source (logged SKIPPED) without removing its config. |

## Sample files

- `data/sample_customers.csv` — 15 rows in the exact `bronze_customers`
  shape, so the CSV source shape is visible without running anything.
- `data/sample_run_log.csv` — 8 rows illustrating SUCCESS, FAILED, and
  SKIPPED run-log entries; every `source_name` matches `config/sources.json`.
