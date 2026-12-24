# SPDX-License-Identifier: Apache-2.0
"""The dashboard's four queries. The service runs them on Krishiv, spark_check.py runs the same text on Spark."""

# `:region` is a named parameter: the chosen region reaches the engine as a value, never as SQL text.
WHERE = "WHERE (:region = 'All' OR s.region = :region)"
REVENUE = "sum(s.quantity * s.unit_price) AS revenue"
JOIN = "FROM sales s JOIN products p ON s.product_id = p.product_id"

QUERIES = {
    "totals": f"SELECT count(*) AS orders, sum(s.quantity) AS units, {REVENUE} FROM sales s {WHERE}",
    "months": f"SELECT date_format(s.sold_on, 'yyyy-MM') AS label, {REVENUE} FROM sales s {WHERE} "
    "GROUP BY label ORDER BY label",
    "categories": f"SELECT p.category AS label, {REVENUE} {JOIN} {WHERE} GROUP BY p.category ORDER BY revenue DESC",
    "products": f"SELECT p.name AS label, {REVENUE} {JOIN} {WHERE} "
    "GROUP BY p.name ORDER BY revenue DESC, label LIMIT 10",
}


def dashboard(spark, region):
    """Runs the four queries for one region. Decimals become strings, so no cent is lost in a float."""
    return {
        name: [
            {k: (v if v is None or isinstance(v, (int, str)) else str(v)) for k, v in row.asDict().items()}
            for row in spark.sql(sql, args={"region": region}).collect()
        ]
        for name, sql in QUERIES.items()
    }
