# SPDX-License-Identifier: Apache-2.0
"""Writes data/sales.parquet (2,000,000 sale lines) and data/products.parquet (200 products) from a fixed seed."""

import datetime
import random
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

N = 2_000_000
rng = random.Random(20261227)
products = range(1, 201)
prices = {p: Decimal(rng.randint(200, 20_000)) / 100 for p in products}
product_id = [rng.randint(1, 200) for _ in range(N)]
start = datetime.date(2026, 1, 1)

sales = pa.table(
    {
        "sale_id": pa.array(range(1, N + 1), pa.int64()),
        "product_id": pa.array(product_id, pa.int32()),
        "region": pa.array([rng.choice(["North", "South", "East", "West"]) for _ in range(N)], pa.string()),
        "quantity": pa.array([rng.randint(1, 5) for _ in range(N)], pa.int32()),
        "unit_price": pa.array([prices[p] for p in product_id], pa.decimal128(8, 2)),
        "sold_on": pa.array([start + datetime.timedelta(days=rng.randrange(365)) for _ in range(N)], pa.date32()),
    }
)
categories = ["Books", "Garden", "Kitchen", "Office", "Toys"]
catalog = pa.table(
    {
        "product_id": pa.array(products, pa.int32()),
        "name": pa.array([f"{categories[p % 5]} item {p:03d}" for p in products], pa.string()),
        "category": pa.array([categories[p % 5] for p in products], pa.string()),
    }
)

data = Path(__file__).parent / "data"
data.mkdir(exist_ok=True)
pq.write_table(sales, data / "sales.parquet", row_group_size=250_000)
pq.write_table(catalog, data / "products.parquet")
print(sales.num_rows, "sale lines,", catalog.num_rows, "products")
