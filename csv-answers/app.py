# SPDX-License-Identifier: Apache-2.0
"""Upload a CSV file, then ask for its columns, a profile and totals. Krishiv runs the SQL inside this process."""

import math
import tempfile
import uuid
import weakref
from collections import OrderedDict
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.concurrency import run_in_threadpool
from krishiv.sql import SparkSession
from krishiv.sql import functions as F

MAX_BYTES = 50_000_000
MAX_FILES = 20
MAX_UPLOADS = 4
NUMBERS = ("tinyint", "smallint", "int", "bigint", "float", "double", "decimal")


@asynccontextmanager
async def lifespan(app: FastAPI):
    with tempfile.TemporaryDirectory(prefix="csv-answers-") as folder:
        app.state.folder = Path(folder)
        app.state.files = OrderedDict()
        app.state.uploading = 0
        app.state.spark = SparkSession.builder.appName("csv-answers").getOrCreate()
        yield
        app.state.spark.stop()


app = FastAPI(lifespan=lifespan)


def column(name: str):
    # Backticks let a header hold spaces or dots.
    return F.col("`" + name.replace("`", "``") + "`")


def plain(value):
    # JSON has no NaN or Infinity, and a date or decimal goes out as a string.
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float) and math.isfinite(value):
        return value
    return str(value)


def read(path: Path):
    # escape='"' reads a doubled quote inside a value; Apache Spark's default escape is a backslash.
    frame = app.state.spark.read.csv(str(path), header=True, inferSchema=True, mode="FAILFAST", escape='"')
    # count() alone parses no column, so a short or long row would get through. Counting every column finds it now.
    rows = frame.agg(F.count("*"), *[F.count(column(name)) for name in frame.columns]).collect()[0][0]
    columns = [{"name": name, "type": kind} for name, kind in frame.dtypes]
    return frame, {"rows": rows, "columns": columns}


class Upload:
    def __init__(self, path: Path, frame, info: dict):
        self.frame = frame
        self.info = info
        # Deletes the file when the list and every running request have let go of it, never while a query reads it.
        weakref.finalize(self, path.unlink, missing_ok=True)


@app.post("/files", status_code=201)
async def upload(request: Request) -> dict:
    # Only the event loop touches the counter, so it needs no lock.
    if app.state.uploading >= MAX_UPLOADS:
        raise HTTPException(503, "too many uploads at once; try again", headers={"Retry-After": "5"})
    app.state.uploading += 1
    try:
        return await store(request)
    finally:
        app.state.uploading -= 1


async def store(request: Request) -> dict:
    file_id = uuid.uuid4().hex
    path = app.state.folder / f"{file_id}.csv"
    size = 0
    try:
        with path.open("wb") as out:
            async for chunk in request.stream():
                size += len(chunk)
                if size > MAX_BYTES:
                    raise HTTPException(413, f"the file is larger than {MAX_BYTES} bytes")
                out.write(chunk)
        if size == 0:
            raise HTTPException(400, "the body is empty; send the CSV file as the request body")
        try:
            frame, info = await run_in_threadpool(read, path)
        except Exception as error:
            # The first line of Spark's message, without the server's temporary path.
            reason = (str(error).splitlines() or [type(error).__name__])[0].replace(path.as_uri(), "the upload")
            hint = "does every row have as many values as the header?"
            raise HTTPException(400, f"cannot read the file as CSV ({hint}): {reason}") from error
    except BaseException:
        path.unlink(missing_ok=True)
        raise
    app.state.files[file_id] = Upload(path, frame, info)
    if len(app.state.files) > MAX_FILES:
        app.state.files.popitem(last=False)
    return {"id": file_id} | info


def find(file_id: str) -> Upload:
    # One lookup: an upload on the event loop may drop the entry at any moment.
    entry = app.state.files.get(file_id)
    if entry is None:
        raise HTTPException(404, "no file with this id; upload it again")
    return entry


@app.get("/files/{file_id}/profile")
def profile(file_id: str) -> dict:
    entry = find(file_id)  # holds the file until this request ends
    frame, info = entry.frame, entry.info
    measures = []
    for i, c in enumerate(info["columns"]):
        value = column(c["name"])
        measures += [
            F.count(value).alias(f"n{i}"),
            F.countDistinct(value).alias(f"d{i}"),
            F.min(value).alias(f"lo{i}"),
            F.max(value).alias(f"hi{i}"),
        ]
    row = frame.agg(*measures).collect()[0]
    return {
        "rows": info["rows"],
        "columns": [
            c
            | {
                "missing": info["rows"] - row[f"n{i}"],
                "distinct": row[f"d{i}"],
                "min": plain(row[f"lo{i}"]),
                "max": plain(row[f"hi{i}"]),
            }
            for i, c in enumerate(info["columns"])
        ],
    }


@app.get("/files/{file_id}/totals")
def totals(
    file_id: str,
    by: str,
    sum: str,
    top: Annotated[int, Query(ge=1, le=1000)] = 10,
) -> list[dict]:
    entry = find(file_id)
    frame, info = entry.frame, entry.info
    types = {c["name"]: c["type"] for c in info["columns"]}
    for name in (by, sum):
        if name not in types:
            raise HTTPException(400, f"no column {name!r}; the columns are {', '.join(types)}")
    if not types[sum].startswith(NUMBERS):
        raise HTTPException(400, f"cannot add up {sum!r}: its type is {types[sum]}")
    rows = (
        frame.groupBy(column(by).alias("key"))
        .agg(F.count("*").alias("rows"), F.sum(column(sum)).alias("total"))
        .orderBy(F.col("total").desc_nulls_last(), F.col("key"))
        .limit(top)
        .collect()
    )
    return [{"key": plain(r["key"]), "rows": r["rows"], "total": plain(r["total"])} for r in rows]
