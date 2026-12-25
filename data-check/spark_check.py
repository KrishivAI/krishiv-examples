# SPDX-License-Identifier: Apache-2.0
"""Run checks.py with PySpark and save the answers to data/expected.json."""

import json

from pyspark.sql import SparkSession

from checks import CHECKS, count_failing, first_failing, register

spark = SparkSession.builder.appName("check").config("spark.sql.session.timeZone", "UTC").getOrCreate()
register(spark)
expected = {
    "spark_version": spark.version,
    "failing": {name: count_failing(spark, name) for name in CHECKS},
    "rows": {name: [row.asDict() for row in first_failing(spark, name, 100).collect()] for name in CHECKS},
}
with open("data/expected.json", "w") as f:
    json.dump(expected, f)
print(f"Apache Spark {spark.version}: {len(CHECKS)} checks in data/expected.json")
