# SPDX-License-Identifier: Apache-2.0
"""Write orders and customers with a known number of broken rows, from a fixed seed."""

import json
import pathlib

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

ORDERS = 2_000_000
CUSTOMERS = 50_000
# How many rows each check must find.
INJECTED = {
    "customer_missing": 137,
    "customer_unknown": 52,
    "order_id_repeated": 29,
    "amount_not_positive": 211,
    "status_unknown": 18,
    "shipped_before_ordered": 73,
    "email_malformed": 41,
}

rng = np.random.default_rng(10)
# Disjoint positions, so one broken row breaks exactly one rule.
positions = rng.permutation(ORDERS)


def take(n):
    global positions
    chosen, positions = positions[:n], positions[n:]
    return chosen


order_id = np.arange(1, ORDERS + 1)
customer_id = rng.integers(1, CUSTOMERS + 1, ORDERS)
amount = rng.integers(100, 500_000, ORDERS)
status = np.array(["new", "paid", "shipped", "cancelled"])[rng.integers(0, 4, ORDERS)].astype("U10")
start = np.datetime64("2026-11-01T00:00:00", "us")
ordered = start + rng.integers(0, 30 * 86_400, ORDERS).astype("timedelta64[s]")
shipped = ordered + rng.integers(3_600, 5 * 86_400, ORDERS).astype("timedelta64[s]")

missing = np.zeros(ORDERS, dtype=bool)
missing[take(INJECTED["customer_missing"])] = True
unknown = take(INJECTED["customer_unknown"])
customer_id[unknown] = CUSTOMERS + 1 + np.arange(len(unknown))
# Each repeated id is one extra row carrying the id of the row before it.
repeated = take(INJECTED["order_id_repeated"] * 2)
for source, copy in repeated.reshape(-1, 2):
    order_id[copy] = order_id[source]
bad_amount = take(INJECTED["amount_not_positive"])
amount[bad_amount] = -rng.integers(0, 1_000, len(bad_amount))
status[take(INJECTED["status_unknown"])] = "shiped"
early = take(INJECTED["shipped_before_ordered"])
shipped[early] = ordered[early] - np.timedelta64(1, "h")

email = np.array([f"customer{n}@example.com" for n in range(1, CUSTOMERS + 1)])
bad_email = rng.choice(CUSTOMERS, INJECTED["email_malformed"], replace=False)
email[bad_email] = [f"customer{n + 1}.example.com" for n in bad_email]

folder = pathlib.Path("data")
folder.mkdir(exist_ok=True)
pq.write_table(
    pa.table(
        {
            "order_id": order_id,
            "customer_id": pa.array(customer_id, mask=missing),
            "amount_cents": amount,
            "status": status,
            "ordered_at": pa.array(ordered, type=pa.timestamp("us", tz="UTC")),
            "shipped_at": pa.array(shipped, type=pa.timestamp("us", tz="UTC")),
        }
    ),
    folder / "orders.parquet",
)
pq.write_table(
    pa.table({"customer_id": np.arange(1, CUSTOMERS + 1), "email": email}),
    folder / "customers.parquet",
)
(folder / "injected.json").write_text(json.dumps(INJECTED))
print(f"{ORDERS:,} orders, {CUSTOMERS:,} customers, {sum(INJECTED.values())} broken rows")
