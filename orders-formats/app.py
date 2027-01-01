# SPDX-License-Identifier: Apache-2.0
"""One endpoint that answers in JSON or in the Arrow stream format, run by Krishiv inside this process."""

import json
from contextlib import asynccontextmanager
from datetime import date
from pathlib import Path
from typing import Annotated

import pyarrow as pa
from fastapi import FastAPI, Header, HTTPException, Query, Response
from krishiv.sql import SparkSession

DATA = Path(__file__).resolve().parent / "data"
ARROW = "application/vnd.apache.arrow.stream"
JSON = "application/json"


@asynccontextmanager
async def lifespan(app: FastAPI):
    spark = SparkSession.builder.appName("orders-formats").getOrCreate()
    spark.read.parquet(str(DATA / "orders.parquet")).createOrReplaceTempView("orders")
    app.state.spark = spark
    yield
    spark.stop()


app = FastAPI(lifespan=lifespan)


def choose(accept: str) -> str:
    """The format the caller asked for, by the q values in the Accept header. JSON wins a tie."""
    weights = {}
    for part in (accept.strip() or "*/*").split(","):
        media, *params = (p.strip().lower() for p in part.split(";"))
        q = 1.0
        for p in params:
            if p.startswith("q="):
                try:
                    q = float(p[2:])
                except ValueError:
                    q = 0.0
        weights[media] = q if 0 <= q <= 1 else 0.0  # "nan" or 2 is not a q value

    def weight(media: str) -> float:
        # The most exact entry decides: the type itself, then application/*, then */*.
        for entry in (media, "application/*", "*/*"):
            if entry in weights:
                return weights[entry]
        return 0.0

    best = max((JSON, ARROW), key=weight)
    if weight(best) <= 0:
        raise HTTPException(406, f"this endpoint answers with {JSON} or {ARROW}", headers={"Vary": "Accept"})
    return best


def arrow_body(table: pa.Table) -> bytes:
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return sink.getvalue().to_pybytes()


def json_body(table: pa.Table) -> bytes:
    # Dates go out as "2026-03-01" and totals as strings, so no cent is lost in a float.
    return json.dumps(table.to_pylist(), default=str, separators=(",", ":")).encode()


@app.get("/orders")
def orders(
    since: date = date(2026, 1, 1),
    country: Annotated[str | None, Query(pattern="^[A-Z]{2}$")] = None,
    limit: Annotated[int, Query(ge=1, le=500_000)] = 1000,
    accept: Annotated[str, Header()] = "*/*",
) -> Response:
    media = choose(accept)
    args = {"since": since, "rows": limit}
    condition = "order_date >= :since"
    if country is not None:
        condition += " AND country = :country"
        args["country"] = country
    table = app.state.spark.sql(
        "SELECT order_id, customer_id, country, order_date, total, coupon FROM orders "
        f"WHERE {condition} ORDER BY order_id LIMIT :rows",
        args=args,
    ).toArrow()
    body = arrow_body(table) if media == ARROW else json_body(table)
    # Vary tells a cache that the answer depends on the Accept header.
    return Response(body, media_type=media, headers={"Vary": "Accept"})
