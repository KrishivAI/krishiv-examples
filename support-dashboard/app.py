# SPDX-License-Identifier: Apache-2.0
"""A support-ticket dashboard: Streamlit draws the page, Krishiv runs Spark SQL inside the same process."""

from pathlib import Path

import pandas as pd
import streamlit as st
from krishiv.sql import SparkSession

from queries import AREAS, PRIORITIES, dashboard

DATA = Path(__file__).resolve().parent / "data"


@st.cache_resource
def session() -> SparkSession:
    spark = SparkSession.builder.appName("support-dashboard").getOrCreate()
    spark.read.parquet(str(DATA / "tickets.parquet")).createOrReplaceTempView("tickets")
    spark.read.format("delta").load(str(DATA / "teams_delta")).createOrReplaceTempView("teams")
    return spark


@st.cache_data(ttl=600)
def load(area: str, priority: str) -> dict:
    return dashboard(session(), area, priority)


st.title("Support tickets")
area = st.sidebar.selectbox("Area", AREAS)
priority = st.sidebar.selectbox("Priority", PRIORITIES)
if st.sidebar.button("Reload data"):
    load.clear()

result = load(area, priority)

totals = result["totals"][0]
left, middle, right = st.columns(3)
left.metric("Tickets", f"{totals['tickets']:,}")
middle.metric("Still open", f"{totals['still_open']:,}")
right.metric("Average hours to resolve", f"{totals['avg_hours']}")

st.subheader("Tickets opened per month")
st.bar_chart(pd.DataFrame(result["months"]), x="month", y="tickets")
st.subheader("By priority")
st.dataframe(pd.DataFrame(result["priorities"]), hide_index=True)
st.subheader("Teams, slowest first")
st.dataframe(pd.DataFrame(result["teams"]), hide_index=True)
