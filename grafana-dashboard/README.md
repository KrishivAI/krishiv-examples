# A Grafana dashboard over a small Krishiv API

A FastAPI service reads 2,000,000 orders from a Parquet file with [Krishiv](https://krishiv.ai) 0.3.2, and a Grafana
dashboard calls it through the Infinity data source. The dashboard's time range and shop filter become query parameters.

Needs Docker with Compose, and Python 3.11 or newer to make the data.

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements-data.txt
python gen_data.py                 # writes data/orders.parquet
cp .env.example .env               # then set GRAFANA_PASSWORD in .env
docker compose up -d --build --wait
```

Open <http://localhost:3000/d/orders>, and sign in as `admin` with that password.

## Check the numbers against Apache Spark

```bash
chmod a+rwx data                   # the Spark image runs as another user and writes expected.json here
docker run --rm -v "$PWD:/work" -w /work apache/spark:4.2.0 /opt/spark/bin/spark-submit --driver-memory 3g spark_check.py
python check.py                    # asks the API the same questions
```

`check.py` compares 45 answers over five time ranges and three shop choices. One range starts and ends
exactly on an order. If you changed `API_PORT` in `.env`, run `API=http://127.0.0.1:<port> python check.py`.

## What this is not

- The API has no authentication. It is published on 127.0.0.1 only; put it behind your own login before others use it.
- Each panel runs its query again on every refresh. Nothing is cached.
- Days are UTC days.

Apache, Apache Spark and Spark are trademarks of the Apache Software Foundation. Grafana is a trademark of Grafana Labs.
This project is not affiliated with or endorsed by either.
