# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Generate synthetic source data
# MAGIC
# MAGIC Creates the four source shapes the framework ingests, deterministically
# MAGIC (seeded), so every reader starts from the same data:
# MAGIC
# MAGIC | Source | Shape | Lands at |
# MAGIC |---|---|---|
# MAGIC | `customers` | CSV files | `/Volumes/main/ingestion_framework/landing/customers/` |
# MAGIC | `orders` | JSON files | `/Volumes/main/ingestion_framework/landing/orders/` |
# MAGIC | `products` | Delta table standing in for a JDBC source table | `main.ingestion_framework.src_products` |
# MAGIC | `clickstream` | JSON payloads standing in for REST responses | `/Volumes/main/ingestion_framework/landing/clickstream/` |
# MAGIC
# MAGIC The data is synthetic and generated. Two behaviours are baked in on
# MAGIC purpose: orders gain a `discount_code` column partway through the month
# MAGIC (schema evolution), and some orders are delivered twice or updated later
# MAGIC (watermark overlap and idempotent replay).

# COMMAND ----------

import random
from datetime import datetime, timedelta

from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

CATALOG = "main"
SCHEMA = "ingestion_framework"
LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/landing"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.landing")

rng = random.Random(42)
BASE = datetime(2026, 1, 1)

FIRST_NAMES = ["Aarav", "Priya", "Rohan", "Sneha", "Arjun", "Kavya", "Vikram",
               "Ananya", "Karan", "Divya", "Aditya", "Meera", "Nikhil", "Ritu"]
LAST_NAMES = ["Sharma", "Nair", "Mehta", "Kulkarni", "Patel", "Reddy", "Singh",
              "Iyer", "Malhotra", "Menon", "Rao", "Joshi", "Verma", "Kapoor"]
CITIES = ["Mumbai", "Bengaluru", "Delhi", "Pune", "Hyderabad", "Chennai", "Jaipur"]
TIERS = ["BRONZE", "SILVER", "GOLD"]


def ts_within(days):
    """A deterministic pseudo-random timestamp inside January 2026."""
    return BASE + timedelta(days=rng.randrange(days), minutes=rng.randrange(24 * 60))


# COMMAND ----------
# MAGIC %md
# MAGIC ## Customers (CSV, full load)

# COMMAND ----------

customer_rows = []
for i in range(1, 201):
    first = rng.choice(FIRST_NAMES)
    last = rng.choice(LAST_NAMES)
    customer_rows.append((
        f"CUST-{i:04d}",
        f"{first} {last}",
        f"{first.lower()}.{last.lower()}{i}@example.com",
        rng.choice(CITIES),
        rng.choice(TIERS),
        ts_within(28),
    ))

customers_schema = StructType([
    StructField("customer_id", StringType(), False),
    StructField("full_name", StringType(), True),
    StructField("email", StringType(), True),
    StructField("city", StringType(), True),
    StructField("tier", StringType(), True),
    StructField("created_at", TimestampType(), True),
])

customers_df = spark.createDataFrame(customer_rows, customers_schema)
(
    customers_df.coalesce(1)
    .write.mode("overwrite")
    .option("header", "true")
    .csv(f"{LANDING}/customers/")
)
print(f"customers: {customers_df.count()} rows written as CSV")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Orders (JSON, incremental on `updated_at`)
# MAGIC
# MAGIC Two file batches land in the same folder. The first has no
# MAGIC `discount_code`; the second adds it — the schema-evolution case the
# MAGIC engine's EVOLVE policy exists for. The second batch also re-delivers
# MAGIC some orders with a newer `updated_at` (a real update) and a few exact
# MAGIC duplicates (a replay), so the watermark overlap is exercised.

# COMMAND ----------

STATUSES = ["PLACED", "SHIPPED", "DELIVERED", "CANCELLED"]


def make_order(order_num, updated_at):
    return (
        f"ORD-{order_num:06d}",
        f"CUST-{rng.randrange(1, 201):04d}",
        updated_at.date().isoformat(),
        round(rng.uniform(199, 9999), 2),
        rng.choice(STATUSES),
        updated_at,
    )


orders_schema_v1 = StructType([
    StructField("order_id", StringType(), False),
    StructField("customer_id", StringType(), True),
    StructField("order_date", StringType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("status", StringType(), True),
    StructField("updated_at", TimestampType(), True),
])

batch1 = [make_order(n, ts_within(20)) for n in range(1, 651)]
batch1_df = spark.createDataFrame(batch1, orders_schema_v1)
batch1_df.write.mode("overwrite").json(f"{LANDING}/orders/")

# Later orders carry the new column; some earlier orders are updated, and a
# few rows are exact re-deliveries of rows already landed.
batch2_base = [make_order(n, BASE + timedelta(days=20) + timedelta(minutes=rng.randrange(11 * 24 * 60)))
               for n in range(651, 1001)]
updates = []
for row in rng.sample(batch1, 50):
    updated = list(row)
    updated[4] = "DELIVERED"
    updated[5] = BASE + timedelta(days=25) + timedelta(minutes=rng.randrange(5 * 24 * 60))
    updates.append(tuple(updated))
duplicates = rng.sample(batch1, 20)

orders_schema_v2 = StructType(orders_schema_v1.fields + [
    StructField("discount_code", StringType(), True),
])
batch2 = [row + (rng.choice(["WELCOME10", "FESTIVE5", None]),) for row in batch2_base]
batch2 += [row + (None,) for row in updates + duplicates]
batch2_df = spark.createDataFrame(batch2, orders_schema_v2)
batch2_df.write.mode("append").json(f"{LANDING}/orders/")

print(f"orders: {batch1_df.count()} + {batch2_df.count()} JSON rows landed "
      f"(1000 distinct order_id values)")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Products (Delta table standing in for a JDBC source)
# MAGIC
# MAGIC There is no live external database here, so a Delta table stands in for
# MAGIC the source system's table. The engine reads it through the same code
# MAGIC path a JDBC read would feed: read, schema check, watermark filter,
# MAGIC merge, log.

# COMMAND ----------

CATEGORIES = ["Electronics", "Apparel", "Home", "Books", "Sports"]
product_rows = []
for i in range(1, 101):
    product_rows.append((
        f"PROD-{i:04d}",
        f"Product {i}",
        rng.choice(CATEGORIES),
        round(rng.uniform(99, 49999), 2),
        ts_within(30),
    ))

products_schema = StructType([
    StructField("product_id", StringType(), False),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("modified_ts", TimestampType(), True),
])

products_df = spark.createDataFrame(product_rows, products_schema)
products_df.write.format("delta").mode("overwrite").saveAsTable(
    f"{CATALOG}.{SCHEMA}.src_products"
)
print(f"products: {products_df.count()} rows in src_products")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Clickstream (JSON payloads standing in for REST responses)
# MAGIC
# MAGIC Each payload nests page details under `properties`, the way a REST API
# MAGIC would return them. The engine flattens that struct on read.

# COMMAND ----------

EVENT_TYPES = ["page_view", "click", "add_to_cart", "purchase", "search"]
PAGES = ["/home", "/products", "/cart", "/checkout", "/search"]
DEVICES = ["mobile", "desktop", "tablet"]

click_rows = []
for i in range(1, 2001):
    click_rows.append((
        f"EVT-{i:06d}",
        f"CUST-{rng.randrange(1, 201):04d}",
        rng.choice(EVENT_TYPES),
        ts_within(31),
        (rng.choice(PAGES), rng.choice(DEVICES)),
    ))

clickstream_schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("user_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_ts", TimestampType(), True),
    StructField("properties", StructType([
        StructField("page_url", StringType(), True),
        StructField("device", StringType(), True),
    ]), True),
])

clickstream_df = spark.createDataFrame(click_rows, clickstream_schema)
clickstream_df.write.mode("overwrite").json(f"{LANDING}/clickstream/")
print(f"clickstream: {clickstream_df.count()} payloads landed")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Next
# MAGIC
# MAGIC Run `02_ingestion_engine` to ingest all four sources. Re-running this
# MAGIC notebook regenerates the same data (seeded), so a fresh start is always
# MAGIC one run away — drop the Bronze tables and control tables first if you
# MAGIC want the watermarks and schema registry reset too.
