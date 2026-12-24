# SPDX-License-Identifier: Apache-2.0
"""Writes data/orders.parquet (2,000,000 orders) and data/customers.parquet (1,000 customers) from a fixed seed."""

import os
import random
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq

N = 2_000_000
rng = random.Random(20261218)
statuses = ["paid", "paid", "paid", "refunded", "pending"]
order_id = list(range(1, N + 1))
customer_id = [rng.randint(1, 1000) for _ in range(N)]
status = [rng.choice(statuses) for _ in range(N)]
amount = [Decimal(rng.randint(100, 50_000)) / 100 for _ in range(N)]
month = [f"2026-{rng.randint(1, 12):02d}" for _ in range(N)]

orders = pa.table(
    {
        "order_id": pa.array(order_id, pa.int64()),
        "customer_id": pa.array(customer_id, pa.int32()),
        "status": pa.array(status, pa.string()),
        "amount": pa.array(amount, pa.decimal128(10, 2)),
        "month": pa.array(month, pa.string()),
    }
)
countries = ["DE", "FR", "IN", "SE", "US"]
ids = list(range(1, 1001))
customers = pa.table(
    {
        "customer_id": pa.array(ids, pa.int32()),
        "country": pa.array([countries[i % 5] for i in ids], pa.string()),
    }
)

os.makedirs("data", exist_ok=True)
pq.write_table(orders, "data/orders.parquet", row_group_size=250_000)
pq.write_table(customers, "data/customers.parquet")
print(orders.num_rows, "orders,", customers.num_rows, "customers")
