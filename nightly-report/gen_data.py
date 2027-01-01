# SPDX-License-Identifier: Apache-2.0
"""Write 30 days of till sales, one Parquet folder per day, from a fixed seed."""

import datetime as dt
import pathlib

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

DAYS = 30
ROWS_PER_DAY = 1_000_000
FIRST_DAY = dt.date(2026, 11, 1)

rng = np.random.default_rng(9)
stores = np.array([f"store-{n:03d}" for n in range(1, 201)])
products = np.array([f"sku-{n:04d}" for n in range(1, 2001)])

for offset in range(DAYS):
    day = FIRST_DAY + dt.timedelta(days=offset)
    folder = pathlib.Path("data/sales") / f"day={day.isoformat()}"
    folder.mkdir(parents=True, exist_ok=True)
    table = pa.table(
        {
            "store": stores[rng.integers(0, len(stores), ROWS_PER_DAY)],
            "product": products[rng.zipf(1.3, ROWS_PER_DAY) % len(products)],
            "quantity": rng.integers(1, 6, ROWS_PER_DAY, dtype=np.int32),
            "price_cents": rng.integers(50, 5000, ROWS_PER_DAY, dtype=np.int64),
        }
    )
    pq.write_table(table, folder / "part-0.parquet")

print(f"{DAYS} days, {DAYS * ROWS_PER_DAY:,} rows in data/sales")
