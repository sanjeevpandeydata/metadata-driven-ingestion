# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Ingestion engine
# MAGIC
# MAGIC One engine, every source. Sources are defined only in
# MAGIC `config/sources.json`; onboarding a new table is a config entry, not a
# MAGIC new notebook. For each enabled source the engine:
# MAGIC
# MAGIC 1. reads the source (dispatch on `source_type`),
# MAGIC 2. checks the incoming schema against `schema_registry`
# MAGIC    (STRICT blocks drift, EVOLVE accepts additive columns),
# MAGIC 3. for INCREMENTAL sources, keeps only rows past the stored watermark,
# MAGIC 4. writes — FULL overwrites, INCREMENTAL merges on the primary key,
# MAGIC 5. only then advances the watermark, and writes one run-log row.
# MAGIC
# MAGIC The write-then-watermark order is deliberate: a crash between the two
# MAGIC replays rows on the next run (at-least-once delivery), and the MERGE on
# MAGIC the primary key makes that replay idempotent — an exactly-once effect.
# MAGIC One source failing never stops the others; the failure is logged and
# MAGIC the engine raises at the end if any source failed.

# COMMAND ----------

import json
import traceback
import uuid
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.sql.window import Window

CATALOG = "main"
SCHEMA = "ingestion_framework"
EPOCH = datetime(1970, 1, 1)

# Additive columns accepted under the EVOLVE policy need Delta schema
# auto-merge during MERGE.
spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")

dbutils.widgets.text(
    "config_path",
    "/Workspace/<your-workspace>/metadata-driven-ingestion/config/sources.json",
    "Path to sources.json (set to your workspace file path)",
)
dbutils.widgets.text(
    "source_filter", "", "Comma-separated source names; empty = all enabled"
)
CONFIG_PATH = dbutils.widgets.get("config_path")
SOURCE_FILTER = [s.strip() for s in dbutils.widgets.get("source_filter").split(",") if s.strip()]


def fq(table):
    return f"{CATALOG}.{SCHEMA}.{table}"


class SchemaDriftError(Exception):
    """Raised when incoming schema violates the source's schema policy."""


# COMMAND ----------
# MAGIC %md
# MAGIC ## Control tables

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {fq('ingestion_config')} (
    source_name STRING, source_type STRING, source_location STRING,
    target_table STRING, load_type STRING, watermark_column STRING,
    primary_key STRING, schema_policy STRING, enabled BOOLEAN,
    updated_at TIMESTAMP
) USING DELTA
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {fq('ingestion_run_log')} (
    run_id STRING, source_name STRING, status STRING,
    rows_read BIGINT, rows_written BIGINT,
    watermark_before TIMESTAMP, watermark_after TIMESTAMP,
    started_at TIMESTAMP, finished_at TIMESTAMP, error_message STRING
) USING DELTA
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {fq('ingestion_watermark')} (
    source_name STRING, watermark_column STRING,
    watermark_value TIMESTAMP, updated_at TIMESTAMP
) USING DELTA
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {fq('schema_registry')} (
    table_name STRING, schema_version BIGINT,
    columns_json STRING, effective_from TIMESTAMP
) USING DELTA
""")

RUN_LOG_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("source_name", StringType(), False),
    StructField("status", StringType(), False),
    StructField("rows_read", LongType(), False),
    StructField("rows_written", LongType(), False),
    StructField("watermark_before", TimestampType(), True),
    StructField("watermark_after", TimestampType(), True),
    StructField("started_at", TimestampType(), True),
    StructField("finished_at", TimestampType(), True),
    StructField("error_message", StringType(), True),
])


def now_utc():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def log_run(run_id, source_name, status, rows_read=0, rows_written=0,
            watermark_before=None, watermark_after=None,
            started_at=None, error_message=None):
    row = [(run_id, source_name, status, rows_read, rows_written,
            watermark_before, watermark_after, started_at, now_utc(),
            error_message)]
    spark.createDataFrame(row, RUN_LOG_SCHEMA).write.format("delta") \
        .mode("append").saveAsTable(fq("ingestion_run_log"))


# COMMAND ----------
# MAGIC %md
# MAGIC ## Config: file is the source of truth, registry mirrors it

# COMMAND ----------


def load_config(path):
    try:
        with open(path) as f:
            sources = json.load(f)
    except FileNotFoundError:
        raise FileNotFoundError(
            f"Config not found at {path}. Set the config_path widget to the "
            "workspace file path of config/sources.json."
        )
    required = {"source_name", "source_type", "source_location", "target_table",
                "load_type", "watermark_column", "primary_key",
                "schema_policy", "enabled"}
    for source in sources:
        missing = required - set(source)
        if missing:
            raise ValueError(f"Source {source.get('source_name')} is missing "
                             f"config fields: {sorted(missing)}")
    return sources


def sync_config_registry(sources):
    rows = [(s["source_name"], s["source_type"], s["source_location"],
             s["target_table"], s["load_type"], s["watermark_column"],
             s["primary_key"], s["schema_policy"], bool(s["enabled"]), now_utc())
            for s in sources]
    schema = StructType([
        StructField("source_name", StringType(), False),
        StructField("source_type", StringType(), False),
        StructField("source_location", StringType(), False),
        StructField("target_table", StringType(), False),
        StructField("load_type", StringType(), False),
        StructField("watermark_column", StringType(), True),
        StructField("primary_key", StringType(), False),
        StructField("schema_policy", StringType(), False),
        StructField("enabled", BooleanType(), False),
        StructField("updated_at", TimestampType(), False),
    ])
    df = spark.createDataFrame(rows, schema)
    df.write.format("delta").mode("overwrite").saveAsTable(fq("ingestion_config"))


# COMMAND ----------
# MAGIC %md
# MAGIC ## Readers — one per `source_type`
# MAGIC
# MAGIC JDBC and REST sources are simulated from staged data because no live
# MAGIC external system is available here. The engine path after the read —
# MAGIC schema check, watermark filter, merge, log — is the same one a real
# MAGIC JDBC or REST connector would feed; only the reader body changes.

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
        # Simulated: a Delta table stands in for the source database table.
        # A live source would use spark.read.format("jdbc") with the
        # connection details held in a secret scope, never in config.
        return spark.table(location)
    if source_type == "REST_PAYLOAD":
        # Simulated: staged JSON payloads stand in for API responses.
        # Flatten the nested properties struct the way a real payload
        # mapping would.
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
# MAGIC ## Schema check against the registry
# MAGIC
# MAGIC First load establishes the baseline (version 1). After that: a dropped
# MAGIC column always fails; a type change always fails (it needs an explicit
# MAGIC migration, not a silent cast); a new column is accepted only under
# MAGIC EVOLVE. Registration of a new version happens after the data write
# MAGIC succeeds, so the registry never claims a schema the table does not have.

# COMMAND ----------


def latest_registered_schema(table_name):
    rows = (spark.table(fq("schema_registry"))
            .filter(F.col("table_name") == table_name)
            .orderBy(F.desc("schema_version")).limit(1).collect())
    if not rows:
        return None, None
    return rows[0]["schema_version"], json.loads(rows[0]["columns_json"])


def register_schema(table_name, version, columns):
    schema = StructType([
        StructField("table_name", StringType(), False),
        StructField("schema_version", LongType(), False),
        StructField("columns_json", StringType(), False),
        StructField("effective_from", TimestampType(), False),
    ])
    row = [(table_name, version, json.dumps(columns, sort_keys=True), now_utc())]
    spark.createDataFrame(row, schema).write.format("delta") \
        .mode("append").saveAsTable(fq("schema_registry"))


def check_schema(source, incoming_columns):
    """Validate incoming columns; return (version, columns) to register
    after a successful write, or None if nothing changed."""
    table_name = source["target_table"]
    version, registered = latest_registered_schema(table_name)
    if registered is None:
        return (1, incoming_columns)

    dropped = sorted(set(registered) - set(incoming_columns))
    if dropped:
        raise SchemaDriftError(
            f"Schema drift blocked for {table_name}: dropped column(s) "
            f"{dropped}. A dropped column always fails, in both policies.")

    type_changes = {
        col: (registered[col], incoming_columns[col])
        for col in registered
        if col in incoming_columns and registered[col] != incoming_columns[col]
    }
    if type_changes:
        raise SchemaDriftError(
            f"Schema drift blocked for {table_name}: type change(s) "
            f"{type_changes}. A type change needs an explicit migration.")

    new_columns = sorted(set(incoming_columns) - set(registered))
    if new_columns:
        if source["schema_policy"] == "STRICT":
            raise SchemaDriftError(
                f"Schema drift blocked by STRICT policy for {table_name}: "
                f"new column(s) {new_columns}.")
        # EVOLVE: accept the additive columns as the next schema version.
        return (version + 1, incoming_columns)
    return None


# COMMAND ----------
# MAGIC %md
# MAGIC ## Watermarks

# COMMAND ----------


def get_watermark(source_name):
    rows = (spark.table(fq("ingestion_watermark"))
            .filter(F.col("source_name") == source_name).collect())
    return rows[0]["watermark_value"] if rows else EPOCH


def set_watermark(source, value):
    schema = StructType([
        StructField("source_name", StringType(), False),
        StructField("watermark_column", StringType(), False),
        StructField("watermark_value", TimestampType(), False),
        StructField("updated_at", TimestampType(), False),
    ])
    update = spark.createDataFrame(
        [(source["source_name"], source["watermark_column"], value, now_utc())],
        schema)
    (DeltaTable.forName(spark, fq("ingestion_watermark")).alias("t")
     .merge(update.alias("s"), "t.source_name = s.source_name")
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())


# COMMAND ----------
# MAGIC %md
# MAGIC ## Write: FULL overwrites, INCREMENTAL merges

# COMMAND ----------


def write_target(source, df):
    target = fq(source["target_table"])
    if source["load_type"] == "FULL" or not spark.catalog.tableExists(target):
        (df.write.format("delta").mode("overwrite")
         .option("overwriteSchema", "true").saveAsTable(target))
        return
    pk = source["primary_key"]
    (DeltaTable.forName(spark, target).alias("t")
     .merge(df.alias("s"), f"t.{pk} = s.{pk}")
     .whenMatchedUpdateAll()
     .whenNotMatchedInsertAll()
     .execute())


def dedup_latest(df, source):
    """One row per primary key: the latest by watermark column. A batch can
    contain an update and its earlier version, or an exact re-delivery;
    MERGE also rejects multiple source rows matching one target row."""
    pk = source["primary_key"]
    wm = source["watermark_column"]
    if wm:
        window = Window.partitionBy(pk).orderBy(F.col(wm).desc())
        return (df.withColumn("_rn", F.row_number().over(window))
                .filter(F.col("_rn") == 1).drop("_rn"))
    return df.dropDuplicates([pk])


# COMMAND ----------
# MAGIC %md
# MAGIC ## Process one source — failures are isolated and logged

# COMMAND ----------


def process_source(run_id, source):
    started_at = now_utc()
    watermark_before = None
    try:
        df = read_source(source)

        wm = source["watermark_column"]
        if wm and dict(df.dtypes).get(wm) == "string":
            df = df.withColumn(wm, F.to_timestamp(F.col(wm)))

        incoming_columns = {f.name: f.dataType.simpleString()
                            for f in df.schema.fields}
        pending_registration = check_schema(source, incoming_columns)

        if source["load_type"] == "INCREMENTAL":
            watermark_before = get_watermark(source["source_name"])
            df = df.filter(F.col(wm) > F.lit(watermark_before))

        rows_read = df.count()
        df = dedup_latest(df, source)
        rows_written = df.count()

        write_target(source, df)

        # Register the new schema version only after the write succeeds.
        if pending_registration is not None:
            version, columns = pending_registration
            register_schema(source["target_table"], version, columns)

        # Advance the watermark only after the write succeeds. A crash
        # before this point replays rows; the MERGE absorbs the replay.
        watermark_after = watermark_before
        if source["load_type"] == "INCREMENTAL" and rows_written > 0:
            watermark_after = df.agg(F.max(wm)).collect()[0][0]
            set_watermark(source, watermark_after)

        log_run(run_id, source["source_name"], "SUCCESS",
                rows_read=rows_read, rows_written=rows_written,
                watermark_before=watermark_before,
                watermark_after=watermark_after, started_at=started_at)
        print(f"{source['source_name']}: SUCCESS "
              f"read={rows_read} written={rows_written}")
        return True
    except Exception as exc:  # isolate: log and let other sources continue
        traceback.print_exc()
        log_run(run_id, source["source_name"], "FAILED",
                watermark_before=watermark_before,
                watermark_after=watermark_before,
                started_at=started_at, error_message=str(exc))
        print(f"{source['source_name']}: FAILED — {exc}")
        return False


# COMMAND ----------
# MAGIC %md
# MAGIC ## Run

# COMMAND ----------

sources = load_config(CONFIG_PATH)
sync_config_registry(sources)
run_id = f"run-{uuid.uuid4().hex[:8]}"
print(f"Run {run_id}: {len(sources)} sources in config")

failures = []
for source in sources:
    if not source["enabled"] or (SOURCE_FILTER
                                  and source["source_name"] not in SOURCE_FILTER):
        log_run(run_id, source["source_name"], "SKIPPED")
        print(f"{source['source_name']}: SKIPPED")
        continue
    if not process_source(run_id, source):
        failures.append(source["source_name"])

print(f"Run {run_id} finished. Failures: {failures or 'none'}")
if failures:
    raise RuntimeError(
        f"Ingestion run {run_id} failed for source(s): {failures}. "
        "Other sources completed; see ingestion_run_log for details. "
        "Retry one source with the source_filter widget — no code change.")
