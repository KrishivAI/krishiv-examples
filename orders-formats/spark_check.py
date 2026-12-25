# SPDX-License-Identifier: Apache-2.0
"""The same questions in PySpark on Apache Spark. Writes data/expected.json."""

import json
from datetime import date

from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("check").getOrCreate()
orders = spark.read.parquet("data/orders.parquet")

CASES = [
    {"limit": 1000},
    {"since": "2026-07-01", "country": "SE", "limit": 100_000},
    {"limit": 200_000},
    {"country": "XX"},
]


def answer(since="2026-01-01", country=None, limit=1000):
    df = orders.filter(F.col("order_date") >= F.lit(date.fromisoformat(since)))
    if country:
        df = df.filter(F.col("country") == country)
    df = df.select("order_id", "customer_id", "country", "order_date", "total", "coupon")
    rows = df.orderBy("order_id").limit(limit).collect()
    return {
        "types": [t for _, t in df.dtypes],
        "rows": [[r[0], r[1], r[2], r[3].isoformat(), str(r[4]), r[5]] for r in rows],
    }


with open("data/expected.json", "w") as out:
    json.dump({"spark_version": spark.version, "cases": [{"query": q} | answer(**q) for q in CASES]}, out)
print("Spark", spark.version, "wrote data/expected.json")
