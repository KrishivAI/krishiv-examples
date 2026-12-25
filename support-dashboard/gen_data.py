# SPDX-License-Identifier: Apache-2.0
"""Writes data/tickets.parquet (1,000,000 support tickets) and data/teams.parquet (12 teams) from a fixed seed."""

import datetime
import random
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

N = 1_000_000
rng = random.Random(20270101)
start = datetime.date(2026, 1, 1)
priority = rng.choices(["low", "normal", "high", "urgent"], weights=[30, 50, 15, 5], k=N)

tickets = pa.table(
    {
        "ticket_id": pa.array(range(1, N + 1), pa.int64()),
        "team_id": pa.array([rng.randint(1, 12) for _ in range(N)], pa.int32()),
        "priority": pa.array(priority, pa.string()),
        "opened_on": pa.array([start + datetime.timedelta(days=rng.randrange(365)) for _ in range(N)], pa.date32()),
        # NULL means the ticket is still open.
        "resolve_hours": pa.array(
            [None if rng.random() < 0.08 else Decimal(rng.randint(5, 2400)) / 10 for _ in range(N)],
            pa.decimal128(6, 1),
        ),
    }
)
areas = ["Billing", "Accounts", "Delivery"]
teams = pa.table(
    {
        "team_id": pa.array(range(1, 13), pa.int32()),
        "team": pa.array([f"{areas[i % 3]} {i // 3 + 1}" for i in range(12)], pa.string()),
        "area": pa.array([areas[i % 3] for i in range(12)], pa.string()),
    }
)

data = Path(__file__).parent / "data"
data.mkdir(exist_ok=True)
pq.write_table(tickets, data / "tickets.parquet", row_group_size=250_000)
pq.write_table(teams, data / "teams.parquet")
print(tickets.num_rows, "tickets,", teams.num_rows, "teams")
