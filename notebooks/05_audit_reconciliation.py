# Databricks notebook source
# MAGIC %md
# MAGIC # 05 — Audit reconciliation
# MAGIC
# MAGIC Correctness is measured, not asserted. For every source in
# MAGIC `config/sources.json` this notebook checks:
# MAGIC
# MAGIC 1. **Key reconciliation** — distinct primary keys in the source vs rows
# MAGIC    in the Bronze target. They must match: every source key landed
# MAGIC    exactly once, however many times it was delivered.
# MAGIC 2. **Run-log reconciliation** — the latest run for the source finished
# MAGIC    SUCCESS, and its watermark did not move backwards.
# MAGIC
# MAGIC Any FAIL raises, so a bad state is loud. One known limit, stated
# MAGIC plainly: deletes in a source system are not propagated by this
# MAGIC framework, so a source that hard-deletes rows will show more Bronze
# MAGIC rows than source keys and fail check 1 — that failure is the signal
# MAGIC to investigate, not noise to silence.

# COMMAND ----------

import json

from pyspark.sql import functions as F

CATALOG = "main"
SCHEMA = "ingestion_framework"


def fq(table):
    return f"{CATALOG}.{SCHEMA}.{table}"


dbutils.widgets.text(
    "config_path",
    "/Workspace/<your-workspace>/metadata-driven-ingestion/config/sources.json",
    "Path to sources.json (set to your workspace file path)",
)
CONFIG_PATH = dbutils.widgets.get("config_path")

with open(CONFIG_PATH) as f:
    sources = json.load(f)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Readers (same dispatch as the engine, read-only here)

# COMMAND ----------


def read_source(source):
    location = source["source_location"]
    source_type = source["source_type"]
    if source_type == "CSV":
        return (spark.read.option("header", "true")
                .option("inferSchema", "true").csv(location))
    if source_type == "JSON":
        return spark.read.json(location)
    if source_type == "JDBC_TABLE":
        # Simulated source table; see 02_ingestion_engine.
        return spark.table(location)
    if source_type == "REST_PAYLOAD":
        raw = spark.read.json(location)
        flat = [c for c in raw.columns if c != "properties"]
        return raw.select(
            *flat,
            F.col("properties.page_url").alias("page_url"),
            F.col("properties.device").alias("device"),
        )
    raise ValueError(f"Unknown source_type: {source_type}")


# COMMAND ----------
# MAGIC %md
# MAGIC ## Reconcile every source

# COMMAND ----------

results = []
for source in sources:
    name = source["source_name"]
    pk = source["primary_key"]
    target = fq(source["target_table"])

    source_keys = read_source(source).select(pk).distinct().count()
    bronze_rows = (spark.table(target).count()
                   if spark.catalog.tableExists(target) else 0)
    keys_ok = source_keys == bronze_rows

    latest = (spark.table(fq("ingestion_run_log"))
              .filter(F.col("source_name") == name)
              .orderBy(F.desc("finished_at")).limit(1).collect())
    if latest:
        last = latest[0]
        log_ok = (
            last["status"] == "SUCCESS"
            and (last["watermark_before"] is None
                 or last["watermark_after"] is None
                 or last["watermark_after"] >= last["watermark_before"])
        )
        log_detail = f"latest run {last['run_id']}: {last['status']}"
    else:
        log_ok = False
        log_detail = "no run-log row found"

    status = "PASS" if (keys_ok and log_ok) else "FAIL"
    results.append((name, source_keys, bronze_rows, log_detail, status))
    print(f"{name}: source keys={source_keys} bronze rows={bronze_rows} "
          f"| {log_detail} | {status}")

# COMMAND ----------

failures = [r[0] for r in results if r[4] == "FAIL"]
if failures:
    raise RuntimeError(
        f"Reconciliation FAILED for source(s): {failures}. "
        "Check ingestion_run_log and the runbook before trusting Bronze.")
print("Reconciliation PASSED for all sources.")
