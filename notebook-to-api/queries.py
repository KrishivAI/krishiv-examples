# SPDX-License-Identifier: Apache-2.0
"""The one place the delivery report is defined. The notebook, the API and the Spark check all import it.

It imports no engine: each caller passes its own SparkSession.
"""

DELIVERY_REPORT = """
SELECT city,
       CAST(date_trunc('WEEK', placed_at) AS DATE)                              AS week,
       count(*)                                                                 AS deliveries,
       count_if(timestampdiff(SECOND, placed_at, delivered_at)
                <= promised_minutes * 60)                                       AS on_time,
       round(100 * count_if(timestampdiff(SECOND, placed_at, delivered_at)
                            <= promised_minutes * 60) / count(*), 2)            AS on_time_percent,
       round(percentile(timestampdiff(SECOND, placed_at, delivered_at), 0.9) / 60, 2)
                                                                                AS p90_minutes
FROM deliveries
WHERE delivered_at IS NOT NULL
  AND placed_at >= :since
  AND placed_at < :until
  AND (:city = 'all' OR city = :city)
GROUP BY ALL
ORDER BY city, week
"""


def register(spark, path="data/deliveries.parquet"):
    """Make the Parquet file readable as the table `deliveries`."""
    spark.read.parquet(path).createOrReplaceTempView("deliveries")


def delivery_report(spark, since, until, city="all"):
    """One row per city and week, for orders placed from `since` up to, not including, `until`."""
    return spark.sql(DELIVERY_REPORT, args={"since": since, "until": until, "city": city})
