# SPDX-License-Identifier: Apache-2.0
"""A REST API with filters and keyset pagination over a Delta table, run by Krishiv inside this process."""

import base64
from contextlib import asynccontextmanager
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Literal

from fastapi import FastAPI, HTTPException, Query
from krishiv.sql import SparkSession

DATA = Path(__file__).resolve().parent / "data"


@asynccontextmanager
async def lifespan(app: FastAPI):
    spark = SparkSession.builder.appName("orders-pages").getOrCreate()
    # The view reads the table's latest version on every query, so appends show up without a restart.
    spark.read.format("delta").load(str(DATA / "orders_delta")).createOrReplaceTempView("orders")
    app.state.spark = spark
    yield
    spark.stop()


app = FastAPI(lifespan=lifespan)


def encode_cursor(order_date: date, order_id: int) -> str:
    return base64.urlsafe_b64encode(f"{order_date.isoformat()}|{order_id}".encode()).decode()


def decode_cursor(cursor: str) -> tuple[date, int]:
    try:
        day, order_id = base64.b64decode(cursor, altchars=b"-_", validate=True).decode().split("|")
        key = date.fromisoformat(day), int(order_id)
        if not 0 <= key[1] < 2**63:
            raise ValueError
    except ValueError:
        raise HTTPException(400, "bad cursor") from None
    return key


@app.get("/orders")
def orders(
    country: Annotated[str | None, Query(pattern="^[A-Z]{2}$")] = None,
    status: Literal["paid", "refunded", "pending"] | None = None,
    min_total: Annotated[Decimal | None, Query(ge=0, max_digits=10, decimal_places=2)] = None,
    since: date | None = None,
    after: str | None = None,
    page_size: Annotated[int, Query(ge=1, le=200)] = 50,
) -> dict:
    """Newest orders first. `after` is the `next` value of the page before."""
    # The SQL text is built only from the fixed strings below. What the caller sent goes in as named parameters.
    conditions, args = ["true"], {}
    for value, name, condition in (
        (country, "country", "country = :country"),
        (status, "status", "status = :status"),
        (min_total, "min_total", "total >= :min_total"),
        (since, "since", "order_date >= :since"),
    ):
        if value is not None:
            conditions.append(condition)
            args[name] = value
    if after is not None:
        args["after_date"], args["after_id"] = decode_cursor(after)
        conditions.append("(order_date < :after_date OR (order_date = :after_date AND order_id < :after_id))")
    # One row more than the page, to know whether there is a next page.
    args["rows"] = page_size + 1
    found = app.state.spark.sql(
        "SELECT order_id, customer_id, country, status, order_date, total FROM orders "
        f"WHERE {' AND '.join(conditions)} "
        "ORDER BY order_date DESC, order_id DESC LIMIT :rows",
        args=args,
    ).toArrow().to_pylist()
    page = found[:page_size]
    more = len(found) > page_size
    return {
        # The total goes out as a string, so no cent is lost in a float.
        "items": [row | {"total": str(row["total"])} for row in page],
        "next": encode_cursor(page[-1]["order_date"], page[-1]["order_id"]) if more else None,
    }
