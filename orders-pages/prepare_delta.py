# SPDX-License-Identifier: Apache-2.0
"""Writes the orders as a Delta table in data/orders_delta, replacing what is there."""

from pathlib import Path

from krishiv.sql import SparkSession

data = Path(__file__).resolve().parent / "data"
spark = SparkSession.builder.getOrCreate()
spark.read.parquet(str(data / "orders.parquet")).write.format("delta").mode("overwrite").save(str(data / "orders_delta"))
print("wrote data/orders_delta")
