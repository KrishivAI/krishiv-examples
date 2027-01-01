# SPDX-License-Identifier: Apache-2.0
"""Write 2,000,000 food deliveries over 13 weeks to data/deliveries.parquet, from a fixed seed."""

import datetime as dt
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

ROWS = 2_000_000
START = dt.datetime(2026, 9, 7, tzinfo=dt.UTC)  # a Monday

rng = np.random.default_rng(8)
start = int(START.timestamp()) * 1_000_000
placed = start + np.sort(rng.integers(0, 13 * 7 * 86_400, ROWS)) * 1_000_000
city = rng.choice(5, ROWS, p=[0.3, 0.25, 0.2, 0.15, 0.1])
minutes = rng.gamma(9.0, 3.4 + 0.25 * city)  # some cities are slower
delivered = placed + (minutes * 60).astype(np.int64) * 1_000_000
cancelled = rng.random(ROWS) < 0.02  # a cancelled order has no delivery time
table = pa.table(
    {
        "placed_at": pa.array(placed, pa.timestamp("us", tz="UTC")),
        "delivered_at": pa.array(delivered, pa.timestamp("us", tz="UTC"), mask=cancelled),
        "city": np.array(["Pune", "Mumbai", "Delhi", "Chennai", "Kolkata"])[city],
        "promised_minutes": pa.array(rng.choice([30, 45, 60], ROWS, p=[0.3, 0.5, 0.2]), pa.int32()),
    }
)
Path("data").mkdir(exist_ok=True)
pq.write_table(table, "data/deliveries.parquet", row_group_size=250_000)
print(f"{table.num_rows:,} orders, {Path('data/deliveries.parquet').stat().st_size / 1e6:.1f} MB")
