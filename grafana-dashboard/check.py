# SPDX-License-Identifier: Apache-2.0
"""Ask the running API every question in data/expected.json and compare. Standard library only."""

import json
import os
import sys
import urllib.error
import urllib.request

API = os.environ.get("API", "http://127.0.0.1:8000")


def get(path):
    with urllib.request.urlopen(API + path, timeout=120) as response:
        return json.load(response)


def status(path):
    try:
        get(path)
    except urllib.error.HTTPError as error:
        return error.code
    return 200


with open("data/expected.json") as f:
    expected = json.load(f)

wrong = figures = 0
for case in expected["cases"]:
    got = get(case["path"])
    figures += sum(len({"orders", "units", "revenue"} & row.keys()) for row in case["answer"])
    # Compared as JSON text, so that 1 and 1.0 count as different.
    if json.dumps(got, sort_keys=True) != json.dumps(case["answer"], sort_keys=True):
        wrong += 1
        print("DIFFERENT", case["path"])

for path, want in (
    ("/totals?from=2000&to=1000", 400),
    ("/totals?from=0", 422),
    ("/totals?from=-1&to=1000", 422),
    ("/products?from=0&to=1000&top=101", 422),
):
    if status(path) != want:
        wrong += 1
        print("WRONG STATUS", path)

print(f"{len(expected['cases'])} answers, {figures:,} figures, Apache Spark {expected['spark_version']}: {wrong} wrong")
sys.exit(wrong > 0)
