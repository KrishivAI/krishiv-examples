# SPDX-License-Identifier: Apache-2.0
"""Write 2,000,000 orders over 90 days to data/orders.parquet, from a fixed seed."""

import datetime as dt
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

ROWS = 2_000_000
START = dt.datetime(2026, 9, 1, tzinfo=dt.UTC)

rng = np.random.default_rng(7)
micros = int(START.timestamp() * 1_000_000) + np.sort(rng.integers(0, 90 * 86_400_000_000, ROWS))
shops = np.array(["Pune", "Mumbai", "Delhi", "Chennai", "Kolkata"])
table = pa.table(
    {
        "ordered_at": pa.array(micros, pa.timestamp("us", tz="UTC")),
        "shop": shops[rng.choice(5, ROWS, p=[0.3, 0.25, 0.2, 0.15, 0.1])],
        "product": np.char.add("P", rng.integers(100, 160, ROWS).astype(str)),
        "units": rng.integers(1, 9, ROWS, dtype=np.int32),
        "paise": rng.integers(500, 250_000, ROWS, dtype=np.int64),
    }
)
Path("data").mkdir(exist_ok=True)
pq.write_table(table, "data/orders.parquet", row_group_size=250_000)
print(f"{table.num_rows:,} orders, {Path('data/orders.parquet').stat().st_size / 1e6:.1f} MB")
