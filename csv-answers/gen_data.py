# SPDX-License-Identifier: Apache-2.0
"""Writes data/sales.csv: 500,000 sales from a fixed seed, with the things real exports have."""

import csv
import random
from datetime import date, datetime, timedelta
from pathlib import Path

rng = random.Random(42)
out = Path(__file__).resolve().parent / "data"
out.mkdir(exist_ok=True)

SHOPS = ["Malmö", "Lund", "Göteborg", "Stockholm, City", "Umeå"]
PRODUCTS = ["coffee", "tea", 'mug "large"', "beans 1 kg", "filter"]

with (out / "sales.csv").open("w", newline="", encoding="utf-8") as f:
    # A quote inside a value is doubled ("mug ""large"""), as spreadsheet exports write it.
    w = csv.writer(f, lineterminator="\n")
    w.writerow(["sale_id", "sold_on", "paid_at", "shop", "product", "units", "price", "discount code"])
    for i in range(1, 500_001):
        day = date(2026, 1, 1) + timedelta(days=rng.randrange(360))
        paid = datetime.combine(day, datetime.min.time()) + timedelta(seconds=rng.randrange(8 * 3600, 20 * 3600))
        w.writerow(
            [
                i,
                day.isoformat(),
                paid.strftime("%Y-%m-%d %H:%M:%S"),
                rng.choice(SHOPS),
                rng.choice(PRODUCTS),
                rng.randrange(1, 9),
                f"{rng.randrange(100, 40000) / 100:.2f}" if rng.random() > 0.01 else "",
                "SPRING" if rng.random() < 0.05 else "",
            ]
        )
print("wrote data/sales.csv")
