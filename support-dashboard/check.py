# SPDX-License-Identifier: Apache-2.0
"""Runs app.py headless for every sidebar choice and compares what it loads and shows with data/expected.json."""

import json
import statistics
import time
from pathlib import Path

import streamlit as st
from krishiv.sql import SparkSession
from streamlit.testing.v1 import AppTest

from queries import AREAS, PRIORITIES, dashboard

HERE = Path(__file__).resolve().parent
spark = json.loads((HERE / "data" / "expected.json").read_text())
app = AppTest.from_file(str(HERE / "app.py"), default_timeout=120).run()
assert not app.exception, app.exception
# The session app.py already built in this process, with the same two views.
krishiv = SparkSession.builder.getOrCreate()


def records(rows):
    """Rows as text, as spark_check.py saved them: Decimals keep every digit."""
    return [[(k, str(v)) for k, v in row.items()] for row in rows]


# The first run above already loaded All/All; forget it, so that every first timing below runs the queries.
st.cache_data.clear()
first, cached = [], []
for area in AREAS:
    for priority in PRIORITIES:
        app.sidebar.selectbox[0].set_value(area)
        app.sidebar.selectbox[1].set_value(priority)
        for times in (first, cached):
            start = time.perf_counter()
            app.run()
            times.append((time.perf_counter() - start) * 1000)
            assert not app.exception, app.exception
        expected = spark["answers"][f"{area}/{priority}"]
        shown = [m.value for m in app.metric]
        totals = expected["totals"][0]
        assert shown[:2] == [f"{totals['tickets']:,}", f"{totals['still_open']:,}"], (area, priority, shown)
        assert shown[2] == str(totals["avg_hours"]), (area, priority, shown)
        for table, name in zip(app.dataframe, ["priorities", "teams"], strict=True):
            assert records(table.value.to_dict("records")) == records(expected[name]), (area, priority, name)
        # A chart has no values to read back in AppTest, so the months are compared on the query itself.
        months = dashboard(krishiv, area, priority)["months"]
        assert records(months) == records(expected["months"]), (area, priority, "months")

rows = sum(len(v) for answer in spark["answers"].values() for v in answer.values())
print(f"{len(spark['answers'])} sidebar choices, {rows} rows equal to Spark {spark['spark_version']}")
print(f"rerun with a new choice: median {statistics.median(first):.0f} ms")
print(f"rerun with a cached choice: median {statistics.median(cached):.0f} ms")
