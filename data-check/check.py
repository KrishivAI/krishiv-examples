# SPDX-License-Identifier: Apache-2.0
"""Compare the running service with PySpark's answers and with the number of rows broken on purpose."""

import json
import sys
import urllib.error
import urllib.request

API = "http://127.0.0.1:8000"


def get(path):
    with urllib.request.urlopen(API + path) as response:
        return json.load(response)


with open("data/expected.json") as f:
    expected = json.load(f)
with open("data/injected.json") as f:
    injected = json.load(f)

wrong = 0
report = get("/checks")
if report != {"passed": False, "failing": injected} or injected != expected["failing"]:
    wrong += 1
    print(f"counts differ: service {report}, Spark {expected['failing']}", file=sys.stderr)

rows = 0
for name, want in expected["rows"].items():
    got = get(f"/checks/{name}?limit=100")
    rows += len(want)
    if not want or got != want:
        wrong += 1
        print(f"{name}: the rows differ from Spark's", file=sys.stderr)

try:
    get("/checks/nothing")
    wrong += 1
    print("an unknown check name was not refused", file=sys.stderr)
except urllib.error.HTTPError as error:
    wrong += error.code != 404

print(f"{len(injected)} checks, {sum(report['failing'].values())} broken rows, all {sum(injected.values())} planted")
print(f"{rows} failing rows compared with Apache Spark {expected['spark_version']}")
print(f"{wrong} wrong")
sys.exit(1 if wrong else 0)
