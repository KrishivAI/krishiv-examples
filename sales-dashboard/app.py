# SPDX-License-Identifier: Apache-2.0
"""A sales dashboard: one page, one JSON endpoint, Spark SQL run by Krishiv inside this process."""

from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal

from fastapi import FastAPI
from fastapi.responses import FileResponse
from krishiv.sql import SparkSession

from queries import dashboard

HERE = Path(__file__).resolve().parent


@asynccontextmanager
async def lifespan(app: FastAPI):
    spark = SparkSession.builder.appName("sales-dashboard").getOrCreate()
    spark.read.parquet(str(HERE / "data" / "sales.parquet")).createOrReplaceTempView("sales")
    spark.read.format("delta").load(str(HERE / "data" / "products_delta")).createOrReplaceTempView("products")
    app.state.spark = spark
    yield
    spark.stop()


app = FastAPI(lifespan=lifespan)


@app.get("/")
def page() -> FileResponse:
    return FileResponse(HERE / "index.html")


@app.get("/api/dashboard")
def api(region: Literal["All", "North", "South", "East", "West"] = "All") -> dict:
    return dashboard(app.state.spark, region)
