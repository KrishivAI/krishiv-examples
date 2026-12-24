# SPDX-License-Identifier: Apache-2.0
"""Run once: writes the product catalog as a Delta table in data/products_delta."""

from pathlib import Path

from krishiv.sql import SparkSession

data = Path(__file__).resolve().parent / "data"
spark = SparkSession.builder.getOrCreate()
spark.read.parquet(str(data / "products.parquet")).write.format("delta").mode("overwrite").save(
    str(data / "products_delta")
)
print("wrote data/products_delta")
