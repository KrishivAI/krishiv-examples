# SPDX-License-Identifier: Apache-2.0
"""The same questions in PySpark on Apache Spark: the whole ordered answer, without paging. Writes data/expected.json."""

import json

from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("check").getOrCreate()
orders = spark.read.parquet("data/orders.parquet")
late = spark.read.parquet("data/new_orders.parquet")

KEYS = ["order_id", "customer_id", "country", "status", "order_date", "total"]


def ordered(df, country=None, status=None, min_total=None, since=None, limit=None):
    if country:
        df = df.filter(F.col("country") == country)
    if status:
        df = df.filter(F.col("status") == status)
    if min_total:
        df = df.filter(F.col("total") >= F.lit(min_total).cast("decimal(10,2)"))
    if since:
        df = df.filter(F.col("order_date") >= F.lit(since).cast("date"))
    df = df.select(KEYS).orderBy(F.col("order_date").desc(), F.col("order_id").desc())
    if limit:
        df = df.limit(limit)
    return [[r[0], r[1], r[2], r[3], r[4].isoformat(), str(r[5])] for r in df.collect()]


WALKS = [
    {"country": "SE", "status": "refunded", "min_total": "900.00", "page_size": 100},
    {"status": "pending", "since": "2026-12-01", "page_size": 200},
    # A few days with thousands of orders each, and an odd page size: pages end in the middle of a day.
    {"country": "IN", "status": "paid", "since": "2026-12-28", "page_size": 37},
    {"country": "XX"},
]
walks = [{"query": q, "rows": ordered(orders, **{k: v for k, v in q.items() if k != "page_size"})} for q in WALKS]

# Paging while orders arrive: page 1 comes from the old table, the rest from the table with the late orders.
moving = {"country": "DE", "status": "refunded", "min_total": "900.00"}
first = ordered(orders, **moving)[:100]
last_date, last_id = first[-1][4], first[-1][0]
after = (F.col("order_date") < F.lit(last_date).cast("date")) | (
    (F.col("order_date") == F.lit(last_date).cast("date")) & (F.col("order_id") < last_id)
)
rest = ordered(orders.union(late).filter(after), **moving)

with open("data/expected.json", "w") as out:
    json.dump(
        {
            "spark_version": spark.version,
            "walks": walks,
            "newest": ordered(orders, limit=150),
            "moving": {"query": moving | {"page_size": 100}, "first": first, "rest": rest},
        },
        out,
    )
print("Spark", spark.version, "wrote data/expected.json")
