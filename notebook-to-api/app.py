# SPDX-License-Identifier: Apache-2.0
"""The dashboard API: the notebook's report over HTTP."""

import datetime as dt
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from krishiv.sql import SparkSession

from queries import delivery_report, register

DELIVERIES = os.environ.get("DELIVERIES", "data/deliveries.parquet")


@asynccontextmanager
async def lifespan(app: FastAPI):
    spark = SparkSession.builder.appName("delivery-api").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    register(spark, DELIVERIES)
    app.state.spark = spark
    yield
    spark.stop()


app = FastAPI(lifespan=lifespan)


@app.get("/deliveries/weekly")
def weekly(since: dt.date, until: dt.date, city: str = "all") -> list[dict]:
    if until <= since:
        raise HTTPException(400, "'until' must be later than 'since'")
    return [row.asDict() for row in delivery_report(app.state.spark, since, until, city).collect()]
