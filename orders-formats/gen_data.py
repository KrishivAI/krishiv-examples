# SPDX-License-Identifier: Apache-2.0
"""Writes data/orders.parquet: 1,000,000 orders from a fixed seed."""

import os
import random
from datetime import date, timedelta
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq

N = 1_000_000
rng = random.Random(20270108)
countries = ["BR", "DE", "FR", "IN", "JP", "SE", "US", "ZA"]
days = [date(2026, 1, 1) + timedelta(n) for n in range(365)]
schema = pa.schema(
    [
        ("order_id", pa.int64()),
        ("customer_id", pa.int32()),
        ("country", pa.string()),
        ("order_date", pa.date32()),
        ("total", pa.decimal128(10, 2)),
        ("coupon", pa.string()),
    ]
)
rows = (
    (
        i,
        rng.randint(1, 50_000),
        rng.choice(countries),
        rng.choice(days),
        Decimal(rng.randint(500, 100_000)) / 100,
        rng.choice(["WELCOME", "SPRING", None, None, None, None, None, None]),
    )
    for i in range(1, N + 1)
)
os.makedirs("data", exist_ok=True)
columns = [pa.array(c, f.type) for c, f in zip(zip(*rows), schema)]
pq.write_table(pa.Table.from_arrays(columns, schema=schema), "data/orders.parquet")
print(N, "orders written")
