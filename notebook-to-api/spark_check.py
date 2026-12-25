# SPDX-License-Identifier: Apache-2.0
"""Run queries.py on Apache Spark with PySpark. Writes data/expected.json."""

import datetime as dt
import json

from pyspark.sql import SparkSession

from queries import delivery_report, register

spark = SparkSession.builder.appName("check").config("spark.sql.session.timeZone", "UTC").getOrCreate()
register(spark)

RANGES = [
    ("2026-09-07", "2026-12-07"),  # all 13 weeks
    ("2026-09-07", "2026-11-02"),  # what the notebook asks
    ("2026-10-14", "2026-10-22"),  # starts and ends inside a week
    ("2025-01-01", "2025-02-01"),  # no orders
]
CITIES = ["all", "Pune", "Mumbai", "Delhi", "Chennai", "Kolkata"]

cases = []
for since, until in RANGES:
    for city in CITIES:
        frame = delivery_report(spark, dt.date.fromisoformat(since), dt.date.fromisoformat(until), city)
        answer = [row.asDict() | {"week": row["week"].isoformat()} for row in frame.collect()]
        cases.append({"since": since, "until": until, "city": city, "answer": answer})

with open("data/expected.json", "w") as out:
    json.dump({"spark_version": spark.version, "cases": cases}, out)
print("Spark", spark.version, "wrote", len(cases), "answers to data/expected.json")
