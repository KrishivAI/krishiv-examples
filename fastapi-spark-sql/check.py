# SPDX-License-Identifier: Apache-2.0
"""Compares the running service with data/expected.json, row by row (JSON and Arrow), times each request, and compares error classes."""

import json
import statistics
import time
import urllib.error
import urllib.request

import pyarrow as pa

BASE = "http://127.0.0.1:8000"
ARROW = "application/vnd.apache.arrow.stream"


def get(path, accept="application/json"):
    request = urllib.request.Request(BASE + path, headers={"Accept": accept})
    with urllib.request.urlopen(request) as response:
        return response.read()


spark = json.load(open("data/expected.json"))
for path, expected in spark["answers"].items():
    as_json = json.loads(get(path))
    table = pa.ipc.open_stream(get(path, ARROW)).read_all()
    as_arrow = [{k: (v if isinstance(v, (int, str)) else str(v)) for k, v in r.items()} for r in table.to_pylist()]
    assert as_json == expected, f"JSON differs for {path}"
    assert as_arrow == expected, f"Arrow differs for {path}"
    times = []
    for _ in range(20):
        start = time.perf_counter()
        get(path)
        times.append((time.perf_counter() - start) * 1000)
    print(f"{path}: {len(expected)} rows equal to Spark {spark['spark_version']}, median {statistics.median(times):.0f} ms")

for path, expected in spark["errors"].items():
    try:
        get(path)
        raise AssertionError(f"{path} did not fail")
    except urllib.error.HTTPError as error:
        code, body = error.code, json.loads(error.read())
    assert {k: body[k] for k in expected} == expected, f"error differs for {path}: {body}"
    print(f"{path}: {code} {body['error_class']} {body['sqlstate']}, the same as Spark")
