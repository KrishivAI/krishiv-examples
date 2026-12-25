# SPDX-License-Identifier: Apache-2.0
"""Writes data/orders.parquet (1,000,000 orders) from a fixed seed, and data/new_orders.parquet (1,000 more)."""

import os
import random
from datetime import date, timedelta
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq

N = 1_000_000
rng = random.Random(20261225)
countries = ["BR", "DE", "FR", "IN", "JP", "SE", "US", "ZA"]
statuses = ["paid"] * 7 + ["refunded"] + ["pending"] * 2
days = [date(2026, 1, 1) + timedelta(n) for n in range(365)]
schema = pa.schema(
    [
        ("order_id", pa.int64()),
        ("customer_id", pa.int32()),
        ("country", pa.string()),
        ("status", pa.string()),
        ("order_date", pa.date32()),
        ("total", pa.decimal128(10, 2)),
    ]
)


def write(path, rows):
    pq.write_table(pa.Table.from_arrays([pa.array(c, f.type) for c, f in zip(zip(*rows), schema)], schema=schema), path)


os.makedirs("data", exist_ok=True)
write(
    "data/orders.parquet",
    (
        (
            i,
            rng.randint(1, 50_000),
            rng.choice(countries),
            rng.choice(statuses),
            rng.choice(days),
            Decimal(rng.randint(500, 100_000)) / 100,
        )
        for i in range(1, N + 1)
    ),
)
# Orders that arrive while a client is paging. Their ids are higher than any other, so in the newest-first order 500
# (dated the newest day) come before every row already there, and 500 (dated the oldest day) come among its last rows.
write(
    "data/new_orders.parquet",
    (
        (N + i, 1, "DE", "refunded", days[-1] if i <= 500 else days[0], Decimal("950.00"))
        for i in range(1, 1001)
    ),
)
print(N, "orders and 1000 late arrivals written")
