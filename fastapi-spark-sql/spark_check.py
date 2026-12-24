# SPDX-License-Identifier: Apache-2.0
"""The same questions in PySpark on Apache Spark. Writes data/expected.json.

customers is read from customers.parquet, the file the Delta table was written from.
"""

import json

from pyspark.errors import PySparkException
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("check").getOrCreate()
orders = spark.read.parquet("data/orders.parquet")
spark.read.parquet("data/customers.parquet").createOrReplaceTempView("customers")
orders.createOrReplaceTempView("orders")


def rows(df):
    return [{k: (v if isinstance(v, (int, str)) else str(v)) for k, v in r.asDict().items()} for r in df.collect()]


def revenue(status="paid", min_amount="0", by="month", since=None):
    df = orders.filter((F.col("status") == status) & (F.col("amount") >= F.lit(min_amount).cast("decimal(10,2)")))
    if since:
        df = df.filter(F.col("month") >= F.date_format(F.lit(since).cast("date"), "yyyy-MM"))
    return rows(
        df.groupBy(F.col(by))
        .agg(F.count("*").alias("orders"), F.sum("amount").alias("revenue"))
        .orderBy(by)
    )


expected = {
    "/revenue": revenue(),
    "/revenue?status=refunded": revenue("refunded"),
    "/revenue?status=pending&min_amount=250.00": revenue("pending", "250.00"),
    "/revenue?by=customer_id": revenue(by="customer_id"),
    "/revenue?since=2026-07-01": revenue(since="2026-07-01"),
    "/top-countries": rows(
        spark.sql(
            "SELECT c.country, count(*) AS orders, sum(o.amount) AS revenue "
            "FROM orders o JOIN customers c ON o.customer_id = c.customer_id "
            "WHERE o.status = 'paid' GROUP BY c.country ORDER BY revenue DESC LIMIT 5"
        )
    ),
}

errors = {}
try:
    revenue(since="soon")
except PySparkException as error:
    errors["/revenue?since=soon"] = {"error_class": error.getCondition(), "sqlstate": error.getSqlState()}

with open("data/expected.json", "w") as out:
    json.dump({"spark_version": spark.version, "answers": expected, "errors": errors}, out)
print("Spark", spark.version, "answered", len(expected), "questions")
