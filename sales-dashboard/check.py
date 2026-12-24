# SPDX-License-Identifier: Apache-2.0
"""Compares the running service with data/expected.json, row by row, and times each region."""

import json
import statistics
import time
import urllib.request
from pathlib import Path

spark = json.loads((Path(__file__).parent / "data" / "expected.json").read_text())
for region, expected in spark["answers"].items():
    times = []
    for _ in range(20):
        start = time.perf_counter()
        with urllib.request.urlopen(f"http://127.0.0.1:8000/api/dashboard?region={region}") as response:
            body = response.read()
        times.append((time.perf_counter() - start) * 1000)
        assert json.loads(body) == expected, f"answers differ for {region}"
    rows = sum(len(v) for v in expected.values())
    print(f"{region}: {rows} rows equal to Spark {spark['spark_version']}, median {statistics.median(times):.0f} ms")
