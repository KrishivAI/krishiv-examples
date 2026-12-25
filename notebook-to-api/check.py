# SPDX-License-Identifier: Apache-2.0
"""Compare the API with Spark's answers, and the notebook with the API."""

import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor

import httpx
import nbformat
from nbclient import NotebookClient

API = os.environ.get("API", "http://127.0.0.1:8000")
expected = json.load(open("data/expected.json"))


def ask(since, until, city):
    params = {"since": since, "until": until, "city": city}
    return httpx.get(f"{API}/deliveries/weekly", params=params, timeout=60).raise_for_status().json()


# 1. Every case Spark answered, sent to the API eight at a time.
cases = expected["cases"]
with ThreadPoolExecutor(8) as pool:
    answers = list(pool.map(lambda c: ask(c["since"], c["until"], c["city"]), cases))
wrong = sum(got != case["answer"] for got, case in zip(answers, cases))
figures = sum(len(row) - 2 for case in cases for row in case["answer"])  # city and week are labels

# 2. The notebook, run from top to bottom, against the API for the same dates.
notebook = nbformat.read("explore.ipynb", as_version=4)
notebook.cells.append(nbformat.v4.new_code_cell('print(report.to_json(orient="records", date_format="iso"))'))
NotebookClient(notebook, timeout=120).execute()
seen = json.loads(notebook.cells[-1].outputs[0]["text"])
seen = [row | {"week": row["week"][:10]} for row in seen]
served = ask("2026-09-07", "2026-11-02", "all")
if seen != served:
    wrong += 1

# 3. A city is a value, never SQL text; a range that ends before it starts is refused.
if ask("2026-09-07", "2026-12-07", "Pune' OR '1'='1") != []:
    wrong += 1
backwards = httpx.get(f"{API}/deliveries/weekly", params={"since": "2026-10-01", "until": "2026-09-01"})
if backwards.status_code != 400:
    wrong += 1

print(f"API: {len(cases)} answers, {figures:,} figures, Apache Spark {expected['spark_version']}")
print(f"notebook: {len(seen)} rows, same as the API: {seen == served}")
print(f"{wrong} wrong")
sys.exit(1 if wrong else 0)
