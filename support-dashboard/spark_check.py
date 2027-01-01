# SPDX-License-Identifier: Apache-2.0
"""The same queries on Apache Spark, for every choice in the sidebar. Writes data/expected.json.

teams is read from teams.parquet, the file the Delta table was written from.
"""

import json

from pyspark.sql import SparkSession

from queries import AREAS, PRIORITIES, dashboard

spark = SparkSession.builder.appName("check").getOrCreate()
spark.read.parquet("data/tickets.parquet").createOrReplaceTempView("tickets")
spark.read.parquet("data/teams.parquet").createOrReplaceTempView("teams")

answers = {f"{a}/{p}": dashboard(spark, a, p) for a in AREAS for p in PRIORITIES}
with open("data/expected.json", "w") as out:
    json.dump({"spark_version": spark.version, "answers": answers}, out, default=str)
print("Spark", spark.version, "answered", len(answers), "choices")
