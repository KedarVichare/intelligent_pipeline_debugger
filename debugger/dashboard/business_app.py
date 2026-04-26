"""
Business dashboard — what an executive or PM sees.

Calm, KPI-driven, no engineering jargon. The dashboard reads the most-recent
pipeline run from the API; if the debugger has detected anomalies it shows a
single banner ("data quality alert: see debugger") rather than the gory
detail. The point is to demonstrate the information-firewall between the
business surface and the engineering surface.
"""
from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

import sys
from pathlib import Path

import altair as alt
import duckdb
import pandas as pd
import streamlit as st

# Streamlit runs this file as __main__, so the parent package isn't on sys.path.
PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from debugger.dashboard.api_client import latest_run, list_runs  # noqa: E402

# DuckDB warehouse path — the runner writes mart tables here.
WAREHOUSE = Path(__file__).resolve().parents[2] / "debugger" / "state" / "warehouse.duckdb"


st.set_page_config(page_title="Yellow Taxi — Executive View", page_icon="🚕", layout="wide")
st.title("Yellow Taxi — Executive View")
st.caption("Daily revenue, zones, demand. Auto-refreshes from the latest pipeline run.")

# ---------------------------------------------------------------------------
# Latest run banner
# ---------------------------------------------------------------------------
try:
    run = latest_run()
except Exception as e:
    st.error(f"Could not reach the pipeline API: {e}")
    st.stop()

if not run:
    st.warning("No pipeline runs yet. Run `python -m base_pipeline.runner --mode clean` to seed data.")
    st.stop()

status = run.get("status")
health = run.get("health_score")
sev = run.get("summary", {}).get("overall_severity", "info")

if status == "failed":
    st.error(
        f"Latest pipeline run **failed** ({run.get('failure_class')}). "
        f"The numbers below are from the previous successful batch. "
        f"On-call engineering has been paged."
    )
elif sev in {"critical", "high"}:
    st.warning(
        f"Data quality alert (severity: **{sev}**). The numbers below have been flagged by the "
        f"debugger and should be treated as preliminary until validated. See the engineering dashboard."
    )
else:
    st.success(f"Pipeline healthy — last refresh score {health}/100, severity {sev}.")


# ---------------------------------------------------------------------------
# KPI strip
# ---------------------------------------------------------------------------
@st.cache_data(ttl=10)
def _query(sql: str) -> pd.DataFrame:
    if not WAREHOUSE.exists():
        return pd.DataFrame()
    with duckdb.connect(str(WAREHOUSE), read_only=True) as con:
        try:
            return con.execute(sql).df()
        except Exception:
            return pd.DataFrame()


# Filter to 2024 — raw NYC TLC parquet contains a small tail of stray
# 2008/2009/2050 timestamps which would otherwise dominate the chart.
daily = _query(
    "SELECT * FROM daily_revenue "
    "WHERE trip_date >= DATE '2024-01-01' AND trip_date < DATE '2025-01-01' "
    "ORDER BY trip_date DESC LIMIT 90"
)
zones = _query("SELECT * FROM revenue_by_zone ORDER BY revenue DESC LIMIT 25")
hourly = _query("SELECT * FROM trip_counts_by_hour ORDER BY pickup_hour")

if daily.empty:
    st.info("Mart tables are not populated yet. Run a clean pipeline batch to populate them.")
    st.stop()

latest = daily.iloc[0]
c1, c2, c3, c4 = st.columns(4)
c1.metric("Trips (latest day)", f"{int(latest['trip_count']):,}")
c2.metric("Revenue (latest day)", f"${latest['revenue']:,.0f}")
c3.metric(
    "Avg fare per trip",
    f"${latest['fare_revenue'] / max(latest['trip_count'], 1):,.2f}",
)
c4.metric("Avg distance", f"{latest['avg_distance']:.2f} mi")


# ---------------------------------------------------------------------------
# Daily revenue trend
# ---------------------------------------------------------------------------
st.subheader("Daily revenue — last 90 days of 2024")
chart = (
    alt.Chart(daily.sort_values("trip_date"))
    .mark_area(opacity=0.7, line=True, color="#2563eb")
    .encode(
        x=alt.X("trip_date:T", title="Day"),
        y=alt.Y("revenue:Q", title="Revenue ($)"),
        tooltip=["trip_date:T", "trip_count:Q", "revenue:Q", "tip_revenue:Q"],
    )
    .properties(height=280)
)
st.altair_chart(chart, width="stretch")


# ---------------------------------------------------------------------------
# Zones + Hourly
# ---------------------------------------------------------------------------
left, right = st.columns(2)
with left:
    st.subheader("Top pickup zones (revenue)")
    if zones.empty:
        st.info("No zone data.")
    else:
        bar = (
            alt.Chart(zones.head(15))
            .mark_bar(color="#0ea5e9")
            .encode(
                x=alt.X("revenue:Q", title="Revenue ($)"),
                y=alt.Y("pickup_location_id:N", sort="-x", title="Pickup Zone"),
                tooltip=["pickup_location_id", "trip_count", "revenue", "avg_fare"],
            )
            .properties(height=380)
        )
        st.altair_chart(bar, width="stretch")

with right:
    st.subheader("Hourly trip volume")
    if hourly.empty:
        st.info("No hourly data.")
    else:
        line = (
            alt.Chart(hourly)
            .mark_line(point=True, color="#16a34a")
            .encode(
                x=alt.X("pickup_hour:O", title="Hour of day"),
                y=alt.Y("trip_count:Q", title="Trips"),
                tooltip=["pickup_hour", "trip_count", "avg_revenue", "avg_passengers"],
            )
            .properties(height=380)
        )
        st.altair_chart(line, width="stretch")


# ---------------------------------------------------------------------------
# Source data freshness
# ---------------------------------------------------------------------------
st.caption(
    f"Source: latest run `{run.get('run_id', '?')}` finished "
    f"{run.get('finished_at', '—')}. Pipeline ID: `{run.get('pipeline_id', '?')}`."
)
