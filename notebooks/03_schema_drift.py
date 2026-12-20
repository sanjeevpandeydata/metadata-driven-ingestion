# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Schema drift, case by case
# MAGIC
# MAGIC A focused walkthrough of the four drift cases against `schema_registry`,
# MAGIC using a scratch table name so the real Bronze registrations are never
# MAGIC touched. The registry rows created here are deleted at the end.
# MAGIC
# MAGIC | Case | STRICT | EVOLVE |
# MAGIC |---|---|---|
# MAGIC | New column | Blocked, nothing written | Accepted, new schema version registered |
# MAGIC | Dropped column | Blocked | Blocked |
# MAGIC | Type change | Blocked | Blocked — needs an explicit migration |
# MAGIC
# MAGIC The check logic below mirrors `check_schema` in `02_ingestion_engine`;
# MAGIC it is repeated here so each case can be run and inspected on its own.

# COMMAND ----------

import json
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

CATALOG = "main"
SCHEMA = "ingestion_framework"
SCRATCH_TABLE = "drift_check_orders"


def fq(table):
    return f"{CATALOG}.{SCHEMA}.{table}"


class SchemaDriftError(Exception):
    pass


def now_utc():
    return datetime.now(timezone.utc).replace(tzinfo=None)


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


def check_schema(table_name, policy, incoming_columns):
    """Same rules as the engine. Returns a pending registration or None."""
    version, registered = latest_registered_schema(table_name)
    if registered is None:
        return (1, incoming_columns)
    dropped = sorted(set(registered) - set(incoming_columns))
    if dropped:
        raise SchemaDriftError(f"dropped column(s) {dropped} — always blocked")
    type_changes = {
        col: (registered[col], incoming_columns[col])
        for col in registered
        if col in incoming_columns and registered[col] != incoming_columns[col]
    }
    if type_changes:
        raise SchemaDriftError(
            f"type change(s) {type_changes} — needs an explicit migration")
    new_columns = sorted(set(incoming_columns) - set(registered))
    if new_columns:
        if policy == "STRICT":
            raise SchemaDriftError(
                f"new column(s) {new_columns} blocked by STRICT policy")
        return (version + 1, incoming_columns)
    return None


def run_case(label, policy, incoming_columns, expect_blocked):
    try:
        pending = check_schema(SCRATCH_TABLE, policy, incoming_columns)
    except SchemaDriftError as exc:
        verdict = "BLOCKED"
        detail = str(exc)
        assert expect_blocked, f"{label}: expected acceptance, got blocked: {exc}"
    else:
        verdict = "ACCEPTED"
        detail = f"pending registration: {pending}"
        assert not expect_blocked, f"{label}: expected blocked, got accepted"
        if pending is not None:
            version, columns = pending
            register_schema(SCRATCH_TABLE, version, columns)
    print(f"{label} [{policy}]: {verdict} — {detail}")


# COMMAND ----------
# MAGIC %md
# MAGIC ## Baseline: first load registers version 1

# COMMAND ----------

BASELINE = {
    "order_id": "string",
    "customer_id": "string",
    "total_amount": "double",
    "updated_at": "timestamp",
}
run_case("baseline first load", "EVOLVE", BASELINE, expect_blocked=False)
run_case("same schema again", "EVOLVE", BASELINE, expect_blocked=False)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Case 1: new column under EVOLVE — accepted, version 2 registered
# MAGIC
# MAGIC This is the `orders` source in the real config: `discount_code`
# MAGIC appears partway through the month and the load continues.

# COMMAND ----------

WITH_DISCOUNT = dict(BASELINE, discount_code="string")
run_case("new column discount_code", "EVOLVE", WITH_DISCOUNT,
         expect_blocked=False)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Case 2: new column under STRICT — blocked, nothing written
# MAGIC
# MAGIC This is the `customers` source: an unexpected column means the
# MAGIC upstream contract changed, and a human reviews it before any load.

# COMMAND ----------

WITH_LOYALTY = dict(WITH_DISCOUNT, loyalty_points="bigint")
run_case("new column loyalty_points", "STRICT", WITH_LOYALTY,
         expect_blocked=True)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Case 3: dropped column — blocked in both policies
# MAGIC
# MAGIC A disappearing column breaks every downstream reader. There is no
# MAGIC policy under which the engine silently accepts it.

# COMMAND ----------

DROPPED = {k: v for k, v in WITH_DISCOUNT.items() if k != "customer_id"}
run_case("dropped customer_id", "EVOLVE", DROPPED, expect_blocked=True)
run_case("dropped customer_id", "STRICT", DROPPED, expect_blocked=True)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Case 4: type change — blocked, needs an explicit migration
# MAGIC
# MAGIC `total_amount` arriving as a string is not a cast the engine should
# MAGIC guess at. The fix is a deliberate migration: fix the source, or
# MAGIC register a new schema version by hand after reviewing the impact
# MAGIC (see the runbook).

# COMMAND ----------

TYPE_CHANGED = dict(WITH_DISCOUNT, total_amount="string")
run_case("total_amount double -> string", "EVOLVE", TYPE_CHANGED,
         expect_blocked=True)
run_case("total_amount double -> string", "STRICT", TYPE_CHANGED,
         expect_blocked=True)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Registry state and cleanup

# COMMAND ----------

display(
    spark.table(fq("schema_registry"))
    .filter(F.col("table_name") == SCRATCH_TABLE)
    .orderBy("schema_version")
)

spark.sql(f"""
DELETE FROM {fq('schema_registry')} WHERE table_name = '{SCRATCH_TABLE}'
""")
print(f"Scratch registrations for {SCRATCH_TABLE} deleted.")
