# SPDX-License-Identifier: Apache-2.0
"""Walks the pages of the running service, compares them with data/expected.json row by row, and times pages."""

import json
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date

from krishiv.sql import SparkSession

from app import encode_cursor

BASE = "http://127.0.0.1:8000/orders"
KEYS = ["order_id", "customer_id", "country", "status", "order_date", "total"]


def get(query):
    with urllib.request.urlopen(f"{BASE}?{urllib.parse.urlencode(query)}") as response:
        return json.load(response)


def page(query):
    body = get(query)
    size = query.get("page_size", 50)
    # A page with a next cursor is full.
    assert len(body["items"]) == size if body["next"] else len(body["items"]) <= size
    return [[item[k] for k in KEYS] for item in body["items"]], body["next"]


def walk(query, total, after=None):
    """Follows `next` to the end. `total` is how many rows the whole answer may have."""
    rows, pages = [], 0
    while True:
        items, after = page(query | ({"after": after} if after else {}))
        rows += items
        pages += 1
        assert pages <= total // query.get("page_size", 50) + 1, f"too many pages for {query}"
        if after is None:
            return rows, pages


spark = json.load(open("data/expected.json"))
version = spark["spark_version"]

for case in spark["walks"]:
    rows, pages = walk(case["query"], len(case["rows"]))
    assert rows == case["rows"], f"rows differ for {case['query']}"
    print(f"{case['query']}: {len(rows)} rows over {pages} pages, equal to Spark {version}")

items, after = page({})
more, _ = page({"after": after})
newest = spark["newest"]
assert items == newest[:50] and more == newest[50:100], "newest pages differ"
print(f"no filter: first two pages equal to Spark {version}")

for query, status in (({"after": "nonsense"}, 400), ({"page_size": 500}, 422), ({"since": "soon"}, 422)):
    try:
        get(query)
        raise AssertionError(f"{query} did not fail")
    except urllib.error.HTTPError as error:
        assert error.code == status, f"{query}: {error.code}"
    print(f"{query}: {status}")

# Time the first page and a page near the end of the million rows.
oldest_day = encode_cursor(date(2026, 1, 2), 0)
for label, query in (("first page", {}), ("page near the end", {"after": oldest_day})):
    assert len(get(query)["items"]) == 50
    times = []
    for _ in range(20):
        start = time.perf_counter()
        get(query)
        times.append((time.perf_counter() - start) * 1000)
    print(f"{label}: median {statistics.median(times):.0f} ms")

# Page while another process appends to the table.
moving = spark["moving"]
first, after = page(moving["query"])
assert first == moving["first"], "page 1 differs before the append"
try:
    spark_session = SparkSession.builder.getOrCreate()
    late = spark_session.read.parquet("data/new_orders.parquet")
    late.write.format("delta").mode("append").save("data/orders_delta")
    rows, pages = walk(moving["query"], len(moving["rest"]), after)
    assert rows == moving["rest"], "pages after the append differ"
    seen = [r[0] for r in first + rows]
    assert len(seen) == len(set(seen)), "a row was returned twice"
    print(
        f"append between pages: {len(seen)} rows, none twice, equal to Spark {version}; "
        f"{sum(r[0] > 1_000_000 for r in rows)} late orders appeared on later pages"
    )
finally:
    subprocess.run([sys.executable, "prepare_delta.py"], check=True)
