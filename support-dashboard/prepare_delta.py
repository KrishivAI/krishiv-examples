# SPDX-License-Identifier: Apache-2.0
"""Run once: writes the team list as a Delta table in data/teams_delta."""

from pathlib import Path

from krishiv.sql import SparkSession

data = Path(__file__).resolve().parent / "data"
spark = SparkSession.builder.getOrCreate()
spark.read.parquet(str(data / "teams.parquet")).write.format("delta").mode("overwrite").save(
    str(data / "teams_delta")
)
print("wrote data/teams_delta")
