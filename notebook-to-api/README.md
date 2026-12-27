# One query for a notebook and a dashboard API

`queries.py` holds a delivery report as Apache Spark SQL. `explore.ipynb` and a FastAPI service (`app.py`) both import
it, and [Krishiv](https://krishiv.ai) 0.3.2 runs it inside each Python process. No JVM.

Needs Python 3.11 or newer on an x86-64-v3 or arm64 CPU.

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
python gen_data.py                 # writes data/deliveries.parquet, 2,000,000 orders
jupyter lab explore.ipynb          # explore; Ctrl+C when done
uvicorn app:app                    # serve on 127.0.0.1:8000; leave it running
```

In a second terminal:

```bash
curl 'http://127.0.0.1:8000/deliveries/weekly?since=2026-10-05&until=2026-10-19&city=Pune'
```

## Check the numbers against Apache Spark

`spark_check.py` runs the same `queries.py` with PySpark. It needs Docker. With the API still running, in the second terminal (with `. .venv/bin/activate`):

```bash
chmod a+rwx data                   # the Spark image runs as another user and writes expected.json here
docker run --rm -v "$PWD:/work" -w /work -e PYTHONDONTWRITEBYTECODE=1 apache/spark:4.2.0 \
  /opt/spark/bin/spark-submit --driver-memory 3g spark_check.py
python check.py                    # asks the API, and runs the notebook
```

## What this is not

- The API has no authentication. Put it behind your own login before others use it.
- The file is read on each request. Nothing is cached.
- Weeks start on Monday, in UTC.

Apache, Apache Spark, Spark and PySpark are trademarks of the Apache Software Foundation. Jupyter is a trademark of
LF Charities. FastAPI is a trademark of its owner. This project is not affiliated with or endorsed by them.
