# SPDX-License-Identifier: Apache-2.0
"""Asks the running service for both formats, compares each with data/expected.json, and measures 200,000 rows."""

import gzip
import json
import statistics
import time
import urllib.error
import urllib.parse
import urllib.request

import pyarrow as pa

if not __debug__:
    raise SystemExit("run without -O: the checks are assert statements")

BASE = "http://127.0.0.1:8000/orders"
ARROW = "application/vnd.apache.arrow.stream"
JSON = "application/json"
KEYS = ["order_id", "customer_id", "country", "order_date", "total", "coupon"]


def get(query, accept=None):
    request = urllib.request.Request(f"{BASE}?{urllib.parse.urlencode(query)}")
    if accept:
        request.add_header("Accept", accept)
    with urllib.request.urlopen(request) as response:
        return response.headers["Content-Type"], response.read()


def json_rows(body):
    return [[item[k] for k in KEYS] for item in json.loads(body)]


def arrow_table(body):
    return pa.ipc.open_stream(body).read_all()


def arrow_rows(table):
    assert table.column_names == KEYS
    return [
        [r["order_id"], r["customer_id"], r["country"], r["order_date"].isoformat(), str(r["total"]), r["coupon"]]
        for r in table.to_pylist()
    ]


spark = json.load(open("data/expected.json"))
version = spark["spark_version"]
SPARK_TYPES = {
    "bigint": pa.int64(),
    "int": pa.int32(),
    "string": pa.string(),
    "date": pa.date32(),
    "decimal(10,2)": pa.decimal128(10, 2),
}

for case in spark["cases"]:
    kind, body = get(case["query"], JSON)
    assert kind == JSON, kind
    assert json_rows(body) == case["rows"], f"JSON differs for {case['query']}"
    kind, body = get(case["query"], ARROW)
    assert kind == ARROW, kind
    table = arrow_table(body)
    assert arrow_rows(table) == case["rows"], f"Arrow differs for {case['query']}"
    types = [pa.string() if f.type in (pa.large_string(), pa.string_view()) else f.type for f in table.schema]
    assert types == [SPARK_TYPES[t] for t in case["types"]], f"types differ: {table.schema}"
    print(f"{case['query']}: {len(case['rows'])} rows, JSON and Arrow equal to Spark {version}")

print("Arrow schema:", ", ".join(f"{f.name} {f.type}" for f in table.schema))

for accept, expected in (
    (None, JSON),
    ("*/*", JSON),
    (f"{ARROW}, */*;q=0.1", ARROW),
    (f"{JSON};q=0.5, {ARROW}", ARROW),
    ("application/*", JSON),
):
    kind, _ = get({"limit": 1}, accept)
    assert kind == expected, f"{accept}: {kind}"
    print(f"Accept {accept}: {kind}")
for query, accept, status in (({}, "text/csv", 406), ({}, f"{JSON};q=0", 406), ({"limit": 500_001}, JSON, 422)):
    try:
        get(query, accept)
        raise AssertionError(f"{query} {accept} did not fail")
    except urllib.error.HTTPError as error:
        assert error.code == status, f"{query} {accept}: {error.code}"
    print(f"{query or 'no query'} with Accept {accept}: {status}")

# 200,000 rows: size on the wire, and the time from the request to a table in the client.
ROWS = {"limit": 200_000}
for name, accept, decode in (("JSON", JSON, json.loads), ("Arrow", ARROW, arrow_table)):
    times = []
    for _ in range(10):
        start = time.perf_counter()
        _, body = get(ROWS, accept)
        received = time.perf_counter()
        table = decode(body)
        done = time.perf_counter()
        assert len(table) == 200_000
        times.append(((received - start) * 1000, (done - received) * 1000, (done - start) * 1000))
    request_ms, decode_ms, total_ms = (statistics.median(t) for t in zip(*times))
    print(
        f"{name}: {len(body) / 1e6:.1f} MB ({len(gzip.compress(body, 6)) / 1e6:.1f} MB gzipped), "
        f"request {request_ms:.0f} ms, decode {decode_ms:.0f} ms, total {total_ms:.0f} ms (medians of 10)"
    )
