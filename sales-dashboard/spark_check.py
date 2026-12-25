# SPDX-License-Identifier: Apache-2.0
"""The same queries on Apache Spark. Writes data/expected.json.

products is read from products.parquet, the file the Delta table was written from.
"""

import json

from pyspark.sql import SparkSession

from queries import dashboard

spark = SparkSession.builder.appName("check").getOrCreate()
spark.read.parquet("data/sales.parquet").createOrReplaceTempView("sales")
spark.read.parquet("data/products.parquet").createOrReplaceTempView("products")

answers = {region: dashboard(spark, region) for region in ["All", "North", "South", "East", "West"]}
with open("data/expected.json", "w") as out:
    json.dump({"spark_version": spark.version, "answers": answers}, out)
print("Spark", spark.version, "answered", len(answers), "regions")
