# SPDX-License-Identifier: Apache-2.0
"""The dashboard's four queries. The app runs them on Krishiv, spark_check.py runs the same text on Spark."""

# The values picked in the sidebar reach the engine as named parameters, never as SQL text.
FROM = (
    "FROM tickets t JOIN teams m ON t.team_id = m.team_id "
    "WHERE (:area = 'All' OR m.area = :area) AND (:priority = 'All' OR t.priority = :priority)"
)
NUMBERS = (
    "count(*) AS tickets, count_if(t.resolve_hours IS NULL) AS still_open, "
    "round(avg(t.resolve_hours), 1) AS avg_hours"
)

QUERIES = {
    "totals": f"SELECT {NUMBERS} {FROM}",
    "months": f"SELECT date_format(t.opened_on, 'yyyy-MM') AS month, count(*) AS tickets {FROM} "
    "GROUP BY month ORDER BY month",
    "priorities": f"SELECT t.priority, {NUMBERS} {FROM} GROUP BY t.priority ORDER BY tickets DESC",
    "teams": f"SELECT m.team, {NUMBERS} {FROM} GROUP BY m.team ORDER BY avg_hours DESC, m.team",
}

AREAS = ["All", "Accounts", "Billing", "Delivery"]
PRIORITIES = ["All", "low", "normal", "high", "urgent"]


def dashboard(spark, area, priority):
    """Runs the four queries for one choice. Returns {name: list of dicts}."""
    args = {"area": area, "priority": priority}
    return {name: [row.asDict() for row in spark.sql(sql, args=args).collect()] for name, sql in QUERIES.items()}
