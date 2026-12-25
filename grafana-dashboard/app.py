# SPDX-License-Identifier: Apache-2.0
"""A small read-only API over a Parquet file of orders, shaped for a Grafana dashboard."""

import os
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import FastAPI, HTTPException, Query
from krishiv.sql import SparkSession
from krishiv.sql import functions as F

ORDERS = os.environ.get("ORDERS", "data/orders.parquet")
# Grafana sends the dashboard's time range as milliseconds since 1970. These bounds are years 1970 and 2100.
Millis = Annotated[int, Query(ge=0, le=4_102_444_800_000)]


@asynccontextmanager
async def lifespan(app: FastAPI):
    spark = SparkSession.builder.appName("orders-api").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    app.state.orders = spark.read.parquet(ORDERS)
    yield
    spark.stop()


app = FastAPI(lifespan=lifespan)


def between(start: int, end: int, shop: str):
    if end <= start:
        raise HTTPException(400, "'to' must be later than 'from'")
    at = F.col("ordered_at")
    frame = app.state.orders.where((at >= F.timestamp_millis(F.lit(start))) & (at < F.timestamp_millis(F.lit(end))))
    return frame if shop == "all" else frame.where(F.col("shop") == shop)


def measures():
    return [F.count("*").alias("orders"), F.sum("units").alias("units"), F.sum("paise").alias("paise")]


def row(r, *keys) -> dict:
    # The money is added up in whole paise and turned into rupees only here. An empty range has no sum.
    money = None if r["paise"] is None else r["paise"] / 100
    return {k: r[k] for k in keys} | {"orders": r["orders"], "units": r["units"], "revenue": money}


@app.get("/daily")
def daily(start: Annotated[Millis, Query(alias="from")], to: Millis, shop: str = "all") -> list[dict]:
    time = F.unix_millis(F.date_trunc("day", F.col("ordered_at"))).alias("time")
    rows = between(start, to, shop).groupBy(time, "shop").agg(*measures()).orderBy("time", "shop").collect()
    return [row(r, "time", "shop") for r in rows]


@app.get("/products")
def products(
    start: Annotated[Millis, Query(alias="from")],
    to: Millis,
    shop: str = "all",
    top: Annotated[int, Query(ge=1, le=100)] = 10,
) -> list[dict]:
    frame = between(start, to, shop).groupBy("product").agg(*measures())
    rows = frame.orderBy(F.col("paise").desc(), F.col("product")).limit(top).collect()
    return [row(r, "product") for r in rows]


@app.get("/totals")
def totals(start: Annotated[Millis, Query(alias="from")], to: Millis, shop: str = "all") -> list[dict]:
    return [row(between(start, to, shop).agg(*measures()).collect()[0])]
