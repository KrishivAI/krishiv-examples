# SPDX-License-Identifier: Apache-2.0
"""The data-check service."""

import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query
from krishiv.sql import SparkSession

from checks import CHECKS, count_failing, first_failing, register

DATA = os.environ.get("DATA", "data")


@asynccontextmanager
async def lifespan(app: FastAPI):
    spark = SparkSession.builder.appName("data-check").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    register(spark, DATA)
    app.state.spark = spark
    yield
    spark.stop()


app = FastAPI(lifespan=lifespan)


@app.get("/checks")
def run_checks() -> dict:
    failing = {name: count_failing(app.state.spark, name) for name in CHECKS}
    return {"passed": not any(failing.values()), "failing": failing}


@app.get("/checks/{name}")
def failing_rows(name: str, limit: int = Query(5, ge=1, le=100)) -> list[dict]:
    if name not in CHECKS:
        raise HTTPException(404, f"no check named {name!r}")
    return [row.asDict() for row in first_failing(app.state.spark, name, limit).collect()]
