# SPDX-License-Identifier: Apache-2.0
"""The same questions in PySpark on Apache Spark. Writes data/expected.json."""

import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("check").getOrCreate()


def read(path):
    return spark.read.csv(path, header=True, inferSchema=True, mode="FAILFAST", escape='"')


def plain(value):
    return value if value is None or isinstance(value, (bool, int, float, str)) else str(value)


sales = read("data/sales.csv")
columns = [{"name": n, "type": t} for n, t in sales.dtypes]
rows = sales.count()

profile = []
for name, kind in sales.dtypes:
    value = F.col(f"`{name}`")
    r = sales.agg(F.count(value), F.countDistinct(value), F.min(value), F.max(value)).collect()[0]
    profile.append(
        {"name": name, "type": kind, "missing": rows - r[0], "distinct": r[1], "min": plain(r[2]), "max": plain(r[3])}
    )

TOTALS = [
    {"by": "shop", "sum": "units", "top": 5},
    {"by": "product", "sum": "price", "top": 3},
    {"by": "discount code", "sum": "units", "top": 10},
    {"by": "sold_on", "sum": "price", "top": 5},
]
totals = []
for q in TOTALS:
    frame = (
        sales.groupBy(F.col(f"`{q['by']}`").alias("key"))
        .agg(F.count("*").alias("rows"), F.sum(F.col(f"`{q['sum']}`")).alias("total"))
        .orderBy(F.col("total").desc_nulls_last(), F.col("key"))
        .limit(q["top"])
    )
    totals.append(
        {"query": q, "answer": [{"key": plain(r[0]), "rows": r[1], "total": plain(r[2])} for r in frame.collect()]}
    )

# Files with a short row or a long row: count() accepts them, reading every column does not.
for name, text in (("short.csv", "a,b\n1,2\n3\n"), ("long.csv", "a,b\n1,2\n3,4,5\n")):
    with open(f"data/{name}", "w") as out:
        out.write(text)
    bad = read(f"data/{name}")
    print(f"{name}: count() gives {bad.count()}")
    try:
        bad.collect()
    except Exception:
        print(f"{name}: reading every column fails")
    else:
        raise SystemExit(f"{name}: Apache Spark read every column without an error")

with open("data/expected.json", "w") as out:
    json.dump(
        {"spark_version": spark.version, "rows": rows, "columns": columns, "profile": profile, "totals": totals}, out
    )
print("Spark", spark.version, "wrote data/expected.json")
