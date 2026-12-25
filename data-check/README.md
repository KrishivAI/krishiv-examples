# A data-check service with FastAPI

A small web service that runs seven data-quality checks on two Apache Parquet files with Apache Spark SQL, on
krishiv 0.3.2. It tells you how many rows break each rule and shows the first of them.

| Endpoint | Answer |
|---|---|
| `GET /checks` | `passed`, and the number of failing rows for each check |
| `GET /checks/{name}?limit=5` | the first failing rows of one check (1 to 100) |

## Run it

Python 3.11 or newer.

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
python gen_data.py
uvicorn app:app --port 8000
```

`gen_data.py` writes 2,000,000 orders and 50,000 customers from a fixed seed, and breaks 561 rows on purpose.
In a second terminal:

```bash
curl localhost:8000/checks
curl 'localhost:8000/checks/email_malformed?limit=3'
```

## The checks

Each check in `checks.py` is one Apache Spark SQL query that returns the rows breaking one rule. Add a check by adding
a query to the dictionary; the endpoints pick it up.

`app.py` and `spark_check.py` set `spark.sql.session.timeZone` to `UTC`, and the queries return timestamps as text, so
the answer does not depend on the time zone of the host. Set the same option if you run a query elsewhere.

## Check the answers against Apache Spark

`spark_check.py` runs the same `checks.py` with PySpark, and `check.py` compares the running service with those
answers and with the number of rows broken on purpose. With the service still running:

```bash
chmod a+rwx data
docker run --rm -v "$PWD:/work" -w /work -e PYTHONDONTWRITEBYTECODE=1 apache/spark:4.2.0 \
  /opt/spark/bin/spark-submit --driver-memory 3g spark_check.py
python check.py
```

The last lines:

```text
7 checks, 561 broken rows, all 561 planted
413 failing rows compared with Apache Spark 4.2.0
0 wrong
```

`chmod` lets the container's user write `data/expected.json`.

## Limits

- Every request reads the files again. That suits a check you run a few times an hour, not one behind every
  page view.
- The service has no authentication. Keep it on an internal network, or put it behind your own gateway: the
  failing rows contain your data.
- The row endpoint returns at most 100 rows.
