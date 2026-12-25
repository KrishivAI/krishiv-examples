# SPDX-License-Identifier: Apache-2.0
"""The same questions in PySpark on Apache Spark. Writes data/expected.json."""

import datetime as dt
import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("check").config("spark.sql.session.timeZone", "UTC").getOrCreate()
orders = spark.read.parquet("data/orders.parquet")


def millis(*when):
    return int(dt.datetime(*when, tzinfo=dt.timezone.utc).timestamp() * 1000)


def order_at(*when):
    # The first order from that moment that falls on a whole millisecond, so a range can start or end exactly on it.
    at = F.col("ordered_at")
    frame = orders.where((at >= F.timestamp_millis(F.lit(millis(*when)))) & (F.unix_micros(at) % 1000 == 0))
    return frame.agg(F.unix_millis(F.min(at))).collect()[0][0]


RANGES = [
    (order_at(2026, 10, 5), order_at(2026, 10, 12)),  # starts and ends exactly on an order
    (millis(2026, 9, 1), millis(2026, 11, 30)),  # all the data
    (millis(2026, 10, 1), millis(2026, 11, 1)),  # one month
    (millis(2026, 9, 15, 9, 30), millis(2026, 9, 17, 18, 45)),  # starts and ends inside a day
    (millis(2025, 1, 1), millis(2025, 2, 1)),  # no orders
]
SHOPS = ["all", "Pune", "Kolkata"]
MEASURES = [F.count("*").alias("orders"), F.sum("units").alias("units"), F.sum("paise").alias("paise")]


def rows(frame, *keys):
    out = []
    for r in frame.collect():
        money = None if r["paise"] is None else r["paise"] / 100
        out.append({k: r[k] for k in keys} | {"orders": r["orders"], "units": r["units"], "revenue": money})
    return out


cases = []
for start, end in RANGES:
    for shop in SHOPS:
        at = F.col("ordered_at")
        frame = orders.where((at >= F.timestamp_millis(F.lit(start))) & (at < F.timestamp_millis(F.lit(end))))
        if shop != "all":
            frame = frame.where(F.col("shop") == shop)
        day = F.unix_millis(F.date_trunc("day", at)).alias("time")
        query = f"from={start}&to={end}&shop={shop}"
        daily = frame.groupBy(day, "shop").agg(*MEASURES).orderBy("time", "shop")
        top = frame.groupBy("product").agg(*MEASURES).orderBy(F.col("paise").desc(), F.col("product")).limit(10)
        cases.append({"path": f"/daily?{query}", "answer": rows(daily, "time", "shop")})
        cases.append({"path": f"/products?{query}", "answer": rows(top, "product")})
        cases.append({"path": f"/totals?{query}", "answer": rows(frame.agg(*MEASURES))})

with open("data/expected.json", "w") as out:
    json.dump({"spark_version": spark.version, "cases": cases}, out)
print("Spark", spark.version, "wrote", len(cases), "answers to data/expected.json")
