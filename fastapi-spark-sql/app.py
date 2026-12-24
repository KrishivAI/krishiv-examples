# SPDX-License-Identifier: Apache-2.0
"""Spark SQL behind a FastAPI endpoint, run by Krishiv inside this process."""

import json
from contextlib import asynccontextmanager
from decimal import Decimal
from pathlib import Path
from typing import Annotated

import pyarrow as pa
from fastapi import FastAPI, Header, Query, Request, Response
from fastapi.responses import JSONResponse
from krishiv.errors import AnalysisException, PySparkException
from krishiv.sql import SparkSession
from krishiv.sql import functions as F

DATA = Path(__file__).resolve().parent / "data"
ARROW_STREAM = "application/vnd.apache.arrow.stream"


@asynccontextmanager
async def lifespan(app: FastAPI):
    # One session for the whole service; each input is registered once.
    spark = SparkSession.builder.appName("orders-api").getOrCreate()
    spark.read.parquet(str(DATA / "orders.parquet")).createOrReplaceTempView("orders")
    spark.read.format("delta").load(str(DATA / "customers_delta")).createOrReplaceTempView("customers")
    app.state.spark = spark
    yield
    spark.stop()


app = FastAPI(lifespan=lifespan)


@app.exception_handler(PySparkException)
def spark_error(request: Request, error: PySparkException) -> JSONResponse:
    """A failed query answers with Spark's error class and SQLSTATE."""
    return JSONResponse(
        status_code=400 if isinstance(error, AnalysisException) else 500,
        content={
            "error_class": error.getCondition(),
            "sqlstate": error.getSqlState(),
            "message": str(error),
        },
    )


def respond(df, accept: str | None) -> Response:
    """JSON rows, or an Arrow IPC stream when the client asks for one."""
    table = df.toArrow()
    if accept and accept.startswith(ARROW_STREAM):
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, table.schema) as writer:
            writer.write_table(table)
        return Response(sink.getvalue().to_pybytes(), media_type=ARROW_STREAM)
    # Decimals go out as strings, so no cent is lost in a float.
    body = json.dumps(table.to_pylist(), default=lambda v: str(v) if isinstance(v, Decimal) else v)
    return Response(body, media_type="application/json")


@app.get("/revenue")
def revenue(
    status: str = "paid",
    min_amount: Annotated[Decimal, Query(ge=0, max_digits=10, decimal_places=2)] = Decimal("0"),
    by: str = "month",
    accept: Annotated[str | None, Header()] = None,
) -> Response:
    """Order count and revenue per month (or another column). Caller input is passed as values, not as SQL."""
    df = (
        app.state.spark.table("orders")
        .filter((F.col("status") == status) & (F.col("amount") >= min_amount))
        .groupBy(F.col(by))
        .agg(F.count("*").alias("orders"), F.sum("amount").alias("revenue"))
        .orderBy(by)
    )
    return respond(df, accept)


@app.get("/top-countries")
def top_countries(
    limit: Annotated[int, Query(ge=1, le=100)] = 5,
    accept: Annotated[str | None, Header()] = None,
) -> Response:
    """Paid revenue per country: the Parquet orders joined with the Delta customers table, in SQL."""
    df = app.state.spark.sql(
        "SELECT c.country, count(*) AS orders, sum(o.amount) AS revenue "
        "FROM orders o JOIN customers c ON o.customer_id = c.customer_id "
        "WHERE o.status = 'paid' "
        "GROUP BY c.country ORDER BY revenue DESC"
    )
    return respond(df.limit(limit), accept)
