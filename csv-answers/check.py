# SPDX-License-Identifier: Apache-2.0
"""Uploads data/sales.csv to the running service and compares every answer with data/expected.json."""

import json
import math
import statistics
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

if not __debug__:
    raise SystemExit("run without -O: the checks are assert statements")

BASE = "http://127.0.0.1:8000/files"


def call(url, body=None):
    with urllib.request.urlopen(urllib.request.Request(url, data=body)) as response:
        return json.load(response)


def timed(url, body=None):
    start = time.perf_counter()
    answer = call(url, body)
    return answer, time.perf_counter() - start


def status_of(url, body=None):
    try:
        call(url, body)
    except urllib.error.HTTPError as error:
        return error.code, json.load(error)["detail"]
    raise AssertionError(f"{url} did not fail")


def same(got, want):
    # Sums of floating-point numbers differ in the last digits between runs and engines.
    if isinstance(want, float):
        return math.isclose(got, want, rel_tol=1e-9)
    if isinstance(want, list):
        return len(got) == len(want) and all(map(same, got, want))
    if isinstance(want, dict):
        return got.keys() == want.keys() and all(same(got[k], want[k]) for k in want)
    return got == want


spark = json.loads(Path("data/expected.json").read_text())
version = spark["spark_version"]
data = Path("data/sales.csv").read_bytes()

uploaded = call(BASE, data)
assert uploaded["rows"] == spark["rows"], uploaded["rows"]
assert uploaded["columns"] == spark["columns"], uploaded["columns"]
print(f"{uploaded['rows']} rows, {len(data) / 1e6:.1f} MB, columns and types equal to Spark {version}")
file = f"{BASE}/{uploaded['id']}"

assert same(call(f"{file}/profile")["columns"], spark["profile"]), "profile differs"
print(f"profile equal to Spark {version}")

for case in spark["totals"]:
    got = call(f"{file}/totals?{urllib.parse.urlencode(case['query'])}")
    assert same(got, case["answer"]), f"totals differ for {case['query']}: {got}"
    print(f"totals {case['query']}: equal to Spark {version}")

for url, body, expected in (
    (BASE, b"a,b\n1,2\n3\n", 400),
    (BASE, b"a,b\n1,2\n3,4,5\n", 400),
    (BASE, b"", 400),
    (BASE, b"a\n" + b"1\n" * 25_000_000, 413),
    (f"{file}/totals?by=nope&sum=units", None, 400),
    (f"{file}/totals?by=shop&sum=product", None, 400),
    (f"{BASE}/nope/profile", None, 404),
):
    status, detail = status_of(url, body)
    assert status == expected, f"{url}: {status} {detail}"
    print(f"{status}: {detail}")

for name, url, body, runs in (
    ("upload", BASE, data, 5),
    ("profile", f"{file}/profile", None, 5),
    ("totals by shop", f"{file}/totals?by=shop&sum=units", None, 10),
):
    times = [timed(url, body)[1] for _ in range(runs)]
    print(f"{name}: median {statistics.median(times):.2f} s of {runs}")
