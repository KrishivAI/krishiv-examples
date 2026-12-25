# SPDX-License-Identifier: Apache-2.0
"""The data checks. Each query returns the rows that break one rule. It imports no engine."""

CHECKS = {
    "customer_missing": """
        SELECT order_id FROM orders WHERE customer_id IS NULL""",
    "customer_unknown": """
        SELECT o.order_id, o.customer_id FROM orders o
        LEFT ANTI JOIN customers c ON o.customer_id = c.customer_id
        WHERE o.customer_id IS NOT NULL""",
    "order_id_repeated": """
        SELECT order_id, count(*) AS copies FROM orders GROUP BY order_id HAVING count(*) > 1""",
    "amount_not_positive": """
        SELECT order_id, amount_cents FROM orders WHERE amount_cents IS NULL OR amount_cents <= 0""",
    "status_unknown": """
        SELECT order_id, status FROM orders
        WHERE status IS NULL OR status NOT IN ('new', 'paid', 'shipped', 'cancelled')""",
    "shipped_before_ordered": """
        SELECT order_id,
               date_format(ordered_at, "yyyy-MM-dd'T'HH:mm:ss'Z'") AS ordered_at,
               date_format(shipped_at, "yyyy-MM-dd'T'HH:mm:ss'Z'") AS shipped_at
        FROM orders WHERE shipped_at < ordered_at""",
    "email_malformed": r"""
        SELECT customer_id, email FROM customers
        WHERE email IS NULL OR NOT email RLIKE '^[^@ ]+@[^@ ]+\\.[^@ ]+$'""",
}


def register(spark, folder="data"):
    """Make the two Parquet files readable as the tables `orders` and `customers`."""
    for name in ("orders", "customers"):
        spark.read.parquet(f"{folder}/{name}.parquet").createOrReplaceTempView(name)


def count_failing(spark, name):
    """How many rows the check returns."""
    return spark.sql(f"SELECT count(*) AS n FROM ({CHECKS[name]})").collect()[0]["n"]


def first_failing(spark, name, limit=5):
    """The first failing rows, in a fixed order."""
    return spark.sql(f"SELECT * FROM ({CHECKS[name]}) ORDER BY ALL LIMIT :limit", args={"limit": limit})
