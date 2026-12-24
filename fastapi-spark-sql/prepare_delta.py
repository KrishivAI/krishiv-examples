# SPDX-License-Identifier: Apache-2.0
"""Run once: writes the customers dimension as a Delta table in data/customers_delta."""

from pathlib import Path

from krishiv.sql import SparkSession

data = Path(__file__).resolve().parent / "data"
spark = SparkSession.builder.getOrCreate()
spark.read.parquet(str(data / "customers.parquet")).write.format("delta").mode("overwrite").save(
    str(data / "customers_delta")
)
print("wrote", data / "customers_delta")
