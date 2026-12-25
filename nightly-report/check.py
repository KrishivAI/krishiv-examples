# SPDX-License-Identifier: Apache-2.0
"""Compare the Parquet files the job wrote with PySpark's answers."""

import json
import sys

import pyarrow.parquet as pq

with open("data/expected.json") as f:
    expected = json.load(f)

figures = wrong = 0
for day, rows in expected["reports"].items():
    written = pq.read_table(f"out/day={day}", partitioning=None).to_pylist()
    figures += sum(len(row) for row in rows)
    if not rows or written != rows:
        wrong += 1
        print(f"{day}: the job's report differs from Spark's", file=sys.stderr)

print(f"{len(expected['reports'])} reports, {figures:,} figures, Apache Spark {expected['spark_version']}")
print(f"{wrong} wrong")
sys.exit(1 if wrong else 0)
