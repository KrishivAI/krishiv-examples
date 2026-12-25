# SPDX-License-Identifier: Apache-2.0
"""Spark SQL behind a FastAPI endpoint, run by Krishiv inside this process."""

import json
import re
from contextlib import asynccontextmanager
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Literal

import pyarrow as pa
from fastapi import FastAPI, Header, Query, Request, Response
from fastapi.responses import JSONResponse
from krishiv.errors import AnalysisException, PySparkException
from krishiv.sql import SparkSession
from krishiv.sql import functions as F

DATA = Path(__file__).resolve().parent / "data"
ARROW_STREAM = "application/vnd.apache.arrow.stream"
QVALUE = re.compile(r"q=(0(\.[0-9]{0,3})?|1(\.0{0,3})?)")  # RFC 9110, 0 to 1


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
        # A bad query or a bad value (SQLSTATE class 22) is the caller's; the rest is ours.
        status_code=400 if isinstance(error, AnalysisException) or (error.getSqlState() or "").startswith("22") else 500,
        content={
            "error_class": error.getCondition(),
            "sqlstate": error.getSqlState(),
            "message": str(error),
        },
    )


def wants_arrow(accept: str | None) -> bool:
    """True when the client prefers the Arrow stream. A wildcard picks it only if JSON is refused.

    A malformed q value counts as 0. A media type listed twice keeps its highest q value.
    """
    quality = {}
    for part in (accept or "").lower().split(","):
        media_type, *params = (piece.strip() for piece in part.split(";"))
        q = 1.0
        for param in params:
            if param.partition("=")[0].strip() == "q":
                q = float(param[2:]) if QVALUE.fullmatch(param) else 0.0
        quality[media_type] = max(q, quality.get(media_type, 0.0))
    json_quality = next((quality[t] for t in ("application/json", "application/*", "*/*") if t in quality), 0.0)
    arrow_quality = quality.get(ARROW_STREAM)
    if arrow_quality is None:
        return json_quality == 0 and quality.get("application/*", quality.get("*/*", 0.0)) > 0
    return arrow_quality > 0 and arrow_quality >= json_quality


def respond(df, accept: list[str] | None) -> Response:
    """JSON rows, or an Arrow IPC stream when the client asks for one."""
    table = df.toArrow()
    if wants_arrow(",".join(accept or [])):  # a repeated Accept header is one list
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, table.schema) as writer:
            writer.write_table(table)
        return Response(sink.getvalue().to_pybytes(), media_type=ARROW_STREAM, headers={"Vary": "Accept"})
    # Decimals go out as strings, so no cent is lost in a float.
    body = json.dumps(table.to_pylist(), default=lambda v: str(v) if isinstance(v, Decimal) else v)
    return Response(body, media_type="application/json", headers={"Vary": "Accept"})


@app.get("/revenue")
def revenue(
    status: str = "paid",
    min_amount: Annotated[Decimal, Query(ge=0, max_digits=10, decimal_places=2)] = Decimal("0"),
    by: Literal["month", "status", "customer_id"] = "month",
    since: str | None = None,
    accept: Annotated[list[str] | None, Header()] = None,
) -> Response:
    """Order count and revenue per month, status or customer. Caller input is passed as values, not as SQL."""
    orders = app.state.spark.table("orders").filter((F.col("status") == status) & (F.col("amount") >= min_amount))
    if since:
        # Months from the month of `since` on. A value that is not a date fails with Spark's error class.
        orders = orders.filter(F.col("month") >= F.date_format(F.lit(since).cast("date"), "yyyy-MM"))
    df = (
        orders.groupBy(F.col(by))
        .agg(F.count("*").alias("orders"), F.sum("amount").alias("revenue"))
        .orderBy(by)
    )
    return respond(df, accept)


@app.get("/top-countries")
def top_countries(
    limit: Annotated[int, Query(ge=1, le=100)] = 5,
    accept: Annotated[list[str] | None, Header()] = None,
) -> Response:
    """Paid revenue per country: the Parquet orders joined with the Delta customers table, in SQL."""
    df = app.state.spark.sql(
        "SELECT c.country, count(*) AS orders, sum(o.amount) AS revenue "
        "FROM orders o JOIN customers c ON o.customer_id = c.customer_id "
        "WHERE o.status = 'paid' "
        "GROUP BY c.country ORDER BY revenue DESC"
    )
    return respond(df.limit(limit), accept)
