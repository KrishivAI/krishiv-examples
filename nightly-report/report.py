# SPDX-License-Identifier: Apache-2.0
"""The nightly report. It imports no engine, so Krishiv and PySpark run the same file."""

import datetime as dt

NIGHTLY_REPORT = """
WITH per_day AS (
    SELECT day, store, product,
           sum(quantity)               AS units,
           sum(quantity * price_cents) AS cents
    FROM sales
    WHERE day BETWEEN :month_start AND :day OR day = :week_before
    GROUP BY day, store, product
),
today AS (
    SELECT store,
           sum(units)                        AS units,
           sum(cents)                        AS cents,
           max_by(product, struct(cents, product)) AS top_product
    FROM per_day WHERE day = :day GROUP BY store
),
week_before AS (
    SELECT store, sum(cents) AS cents FROM per_day WHERE day = :week_before GROUP BY store
),
month_to_date AS (
    SELECT store, sum(cents) AS cents FROM per_day WHERE day >= :month_start AND day <= :day GROUP BY store
)
SELECT rank() OVER (ORDER BY t.cents DESC)                  AS rank,
       t.store,
       t.units,
       t.cents,
       w.cents                                              AS cents_week_before,
       round(100 * (t.cents - w.cents) / w.cents, 2)        AS change_percent,
       m.cents                                              AS cents_month_to_date,
       t.top_product
FROM today t
JOIN month_to_date m USING (store)
LEFT JOIN week_before w USING (store)
ORDER BY rank, store
"""


def nightly_report(spark, day, path="data/sales"):
    """One row per store for `day`, with the same weekday a week earlier and the month so far."""
    spark.read.parquet(path).createOrReplaceTempView("sales")
    args = {"day": day, "week_before": day - dt.timedelta(days=7), "month_start": day.replace(day=1)}
    return spark.sql(NIGHTLY_REPORT, args=args)
