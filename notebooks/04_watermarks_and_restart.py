# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Watermarks, restart, retry, and backfill
# MAGIC
# MAGIC The engine advances a source's watermark only after the data write
# MAGIC succeeds. That ordering is the whole restart story:
# MAGIC
# MAGIC - **Crash before the write** — nothing landed, watermark unchanged,
# MAGIC   the next run reads the same rows.
# MAGIC - **Crash after the write, before the watermark update** — rows landed,
# MAGIC   watermark unchanged, the next run replays them. The MERGE on the
# MAGIC   primary key absorbs the replay, so Bronze does not duplicate.
# MAGIC - **One source failed** — the others completed. Retry just that source
# MAGIC   with the engine's `source_filter` widget; no code change.
# MAGIC - **Backfill** — reset a watermark to an earlier point and re-run that
# MAGIC   source. The replay is idempotent for the same reason.
# MAGIC
# MAGIC Mutating cells below are guarded by a `confirm` widget that defaults
# MAGIC to `false`, so running this notebook top to bottom changes nothing
# MAGIC until you opt in.

# COMMAND ----------

from datetime import datetime, timedelta, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

CATALOG = "main"
SCHEMA = "ingestion_framework"


def fq(table):
    return f"{CATALOG}.{SCHEMA}.{table}"


dbutils.widgets.text("confirm", "false",
                     "Set to true to run the mutating cells")
dbutils.widgets.text("source_name", "orders", "Source to operate on")
CONFIRM = dbutils.widgets.get("confirm").strip().lower() == "true"
SOURCE_NAME = dbutils.widgets.get("source_name").strip()

# COMMAND ----------
# MAGIC %md
# MAGIC ## Inspect: current watermarks and the recent run log

# COMMAND ----------

display(spark.table(fq("ingestion_watermark")).orderBy("source_name"))

display(
    spark.table(fq("ingestion_run_log"))
    .orderBy(F.desc("finished_at"))
    .limit(20)
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Simulate a crash after the write, before the watermark update
# MAGIC
# MAGIC Moving the watermark backwards reproduces exactly the state a crash
# MAGIC in that window leaves behind. Re-running the engine for this source
# MAGIC then replays the overlap — and the Bronze row count must not move,
# MAGIC because every replayed row merges onto its existing primary key.
# MAGIC
# MAGIC Steps: set `confirm` to `true`, run the cell below, re-run
# MAGIC `02_ingestion_engine` with `source_filter` set to this source, then
# MAGIC run the verification cell.

# COMMAND ----------

TARGET_TABLES = {
    "customers": "bronze_customers",
    "orders": "bronze_orders",
    "products": "bronze_products",
    "clickstream": "bronze_clickstream",
}
WATERMARK_COLUMNS = {
    "orders": "updated_at",
    "products": "modified_ts",
    "clickstream": "event_ts",
}

target = TARGET_TABLES[SOURCE_NAME]
count_before = spark.table(fq(target)).count()
print(f"{target}: {count_before} rows before replay")

if CONFIRM and SOURCE_NAME in WATERMARK_COLUMNS:
    rows = (spark.table(fq("ingestion_watermark"))
            .filter(F.col("source_name") == SOURCE_NAME).collect())
    current = rows[0]["watermark_value"]
    rewound = current - timedelta(days=7)
    schema = StructType([
        StructField("source_name", StringType(), False),
        StructField("watermark_column", StringType(), False),
        StructField("watermark_value", TimestampType(), False),
        StructField("updated_at", TimestampType(), False),
    ])
    update = spark.createDataFrame(
        [(SOURCE_NAME, WATERMARK_COLUMNS[SOURCE_NAME], rewound,
          datetime.now(timezone.utc).replace(tzinfo=None))], schema)
    (DeltaTable.forName(spark, fq("ingestion_watermark")).alias("t")
     .merge(update.alias("s"), "t.source_name = s.source_name")
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    print(f"Watermark for {SOURCE_NAME} rewound: {current} -> {rewound}. "
          "Now re-run 02_ingestion_engine with "
          f"source_filter={SOURCE_NAME}, then run the next cell.")
elif CONFIRM:
    print(f"{SOURCE_NAME} is a FULL source and has no watermark to rewind.")
else:
    print("confirm=false: watermark not changed.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Verify the replay was idempotent

# COMMAND ----------

count_after = spark.table(fq(target)).count()
print(f"{target}: {count_after} rows after replay "
      f"(was {count_before} before the rewind)")
print("Expected: the count is unchanged — replayed rows merged onto "
      "existing primary keys instead of duplicating.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Single-source retry
# MAGIC
# MAGIC No code change and no special notebook: re-run `02_ingestion_engine`
# MAGIC with the `source_filter` widget set to the failed source name. Sources
# MAGIC whose watermarks already advanced read only newer rows, so a retry
# MAGIC never redoes completed work. To pause a source instead, set its
# MAGIC `enabled` flag to `false` in `config/sources.json`; the engine logs it
# MAGIC as SKIPPED and carries on with the rest.

# COMMAND ----------
# MAGIC %md
# MAGIC ## Backfill: reset a watermark and replay a window
# MAGIC
# MAGIC Setting the watermark to the start of the window you want reloaded,
# MAGIC then re-running that one source, replays the whole window through the
# MAGIC same MERGE. Use this after an upstream fix (for example, corrected
# MAGIC amounts re-published with their original `updated_at` values — note
# MAGIC the correction must carry a watermark value inside the replayed
# MAGIC window, or the filter will not see it).
# MAGIC
# MAGIC Guarded by `confirm`, like the rewind above. Edit `BACKFILL_FROM`
# MAGIC before running.

# COMMAND ----------

BACKFILL_FROM = datetime(2026, 1, 1)

if CONFIRM and SOURCE_NAME in WATERMARK_COLUMNS:
    schema = StructType([
        StructField("source_name", StringType(), False),
        StructField("watermark_column", StringType(), False),
        StructField("watermark_value", TimestampType(), False),
        StructField("updated_at", TimestampType(), False),
    ])
    update = spark.createDataFrame(
        [(SOURCE_NAME, WATERMARK_COLUMNS[SOURCE_NAME], BACKFILL_FROM,
          datetime.now(timezone.utc).replace(tzinfo=None))], schema)
    (DeltaTable.forName(spark, fq("ingestion_watermark")).alias("t")
     .merge(update.alias("s"), "t.source_name = s.source_name")
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    print(f"Watermark for {SOURCE_NAME} reset to {BACKFILL_FROM}. "
          "Re-run 02_ingestion_engine with "
          f"source_filter={SOURCE_NAME} to replay the window.")
elif CONFIRM:
    print(f"{SOURCE_NAME} is a FULL source: a backfill is just a re-run, "
          "the target is overwritten.")
else:
    print("confirm=false: watermark not reset.")
