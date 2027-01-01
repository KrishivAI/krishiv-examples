# Nightly report job in a small container

A batch job that reads 30 days of till sales (30,000,000 rows of Apache Parquet) and writes one day's report per
store, inside a container limited to 512 MiB. The Apache Spark SQL runs in the Python process with
[Krishiv](https://pypi.org/project/krishiv/), with no JVM. The same `report.py` is checked with PySpark.

You need Docker on an x86-64-v3 or arm64 machine.

```bash
docker build -t krishiv-examples-nightly .
mkdir -p data out
RUN="docker run --rm --user $(id -u):$(id -g) -v $PWD/data:/app/data -v $PWD/out:/app/out"
$RUN --entrypoint python krishiv-examples-nightly gen_data.py      # about 126 MB in data/
$RUN --memory 512m --memory-swap 512m --cpus 2 krishiv-examples-nightly --day 2026-11-27
```

The job writes `out/day=2026-11-27/` and exits with status 0, or with status 3 when there are no sales for the day. Other failures exit with other statuses.
Without `--day` it takes yesterday (UTC).
Next to the Parquet files the output folder holds `_SUCCESS` and `_krishiv_log/`; pyarrow skips names that start with `_`.

## Run it every night

A crontab line, with your own paths (the data here is generated and ends on 2026-11-30, so feed it your own first):

```text
30 1 * * * docker run --rm --memory 512m --memory-swap 512m -v /srv/sales:/app/data/sales:ro -v /srv/reports:/app/out krishiv-examples-nightly --day $(date -d yesterday +\%F)
```

The line passes the day itself: without `--day` the job takes yesterday in UTC, which at 01:30 on a host east of UTC
can be the day before the one you want. `crontab` needs `%` written as `\%`.

`/srv/sales` holds one `day=YYYY-MM-DD/` folder of Apache Parquet files per day. `/srv/reports` must be writable by the
image's user (uid 1000), or pass `--user`.

## Check against Apache Spark

```bash
for day in 2026-11-01 2026-11-08 2026-11-15 2026-11-27 2026-11-30; do
  $RUN --memory 512m --memory-swap 512m --cpus 2 krishiv-examples-nightly --day $day
done
chmod a+rwx data                   # the Spark image runs as another user and writes expected.json here
docker run --rm -v "$PWD:/work" -w /work -e PYTHONDONTWRITEBYTECODE=1 apache/spark:4.2.0 \
  /opt/spark/bin/spark-submit --driver-memory 3g spark_check.py
$RUN --entrypoint python krishiv-examples-nightly check.py
```

## Limits

- One run on one machine; no retries, alerting or scheduling beyond cron.
- Each run replaces that day's folder.
- The Python API of Krishiv is not stable before 1.0, so the version is pinned.

Apache, Apache Parquet, Apache Spark, Spark and PySpark are trademarks of the Apache Software Foundation. Docker is a
trademark of Docker, Inc. This project is not affiliated with or endorsed by them.
