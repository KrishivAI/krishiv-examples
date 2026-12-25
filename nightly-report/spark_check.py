# SPDX-License-Identifier: Apache-2.0
"""Run report.py with PySpark and save the answers to data/expected.json."""

import datetime as dt
import json

from pyspark.sql import SparkSession

from report import nightly_report

DAYS = ["2026-11-01", "2026-11-08", "2026-11-15", "2026-11-27", "2026-11-30"]

spark = SparkSession.builder.appName("check").config("spark.sql.session.timeZone", "UTC").getOrCreate()
reports = {
    day: [row.asDict() for row in nightly_report(spark, dt.date.fromisoformat(day)).collect()]
    for day in DAYS
}
with open("data/expected.json", "w") as f:
    json.dump({"spark_version": spark.version, "reports": reports}, f)
print(f"Apache Spark {spark.version}: {len(reports)} reports in data/expected.json")
