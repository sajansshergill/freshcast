"""Streamlit deployment entrypoint for FreshCast.

Streamlit Cloud auto-detects this file at the repository root. The app builds a
small demo run in memory so the dashboard works even when no local parquet files
exist on the deployment host.
"""
from __future__ import annotations

import os

os.environ.setdefault("LOKY_MAX_CPU_COUNT", "2")
os.environ.setdefault("MPLCONFIGDIR", "/tmp/matplotlib")

import pandas as pd
import streamlit as st

from features.build_features import build as build_features
from forecast import lgbm
from generator import emit, faults
from serving.dashboard import build_dashboard_context_from_frames

FAULT_OPTIONS = {
    "Clean run": None,
    "Freshness drop": "freshness_drop",
    "Schema drift": "schema_drift",
    "Promo mislabel": "promo_mislabel",
    "Volume spike": "volume_spike",
}


@st.cache_data(show_spinner="Running FreshCast demo pipeline...")
def run_demo(stores: int, days: int, seed: int, fault_name: str | None) -> tuple[dict, pd.DataFrame]:
    feeds = emit.generate(stores=stores, days=days, seed=seed)
    if fault_name:
        feeds = faults.apply(fault_name, feeds, seed=seed)

    features = build_features(feeds["transactions"], use_dask=False)
    forecast = lgbm.fit_predict(features)
    label = f"{stores} stores, {days} days" + (f", fault={fault_name}" if fault_name else ", clean")
    context = build_dashboard_context_from_frames(forecast, feeds, label)
    return context, forecast


def _table(rows: list[dict]) -> pd.DataFrame:
    return pd.DataFrame(rows)


st.set_page_config(page_title="FreshCast Dashboard", page_icon="FC", layout="wide")

st.title("FreshCast Operator Dashboard")
st.caption("Demand forecast health, quarantine queue, and over-ordering risk.")

with st.sidebar:
    st.header("Demo Run")
    stores = st.slider("Stores", 5, 100, 20, step=5)
    days = st.slider("History days", 14, 90, 45, step=1)
    seed = st.number_input("Seed", min_value=1, max_value=9999, value=7)
    fault_label = st.selectbox("Fault scenario", list(FAULT_OPTIONS))
    st.caption("The app generates synthetic feeds and runs the gate/model path in memory.")

context, forecast = run_demo(stores, days, int(seed), FAULT_OPTIONS[fault_label])
gate = context["gate"]
forecast_summary = context["forecast"]

cols = st.columns(4)
cols[0].metric("Forecast rows", f"{forecast_summary['rows']:,}")
cols[1].metric("Stores", f"{forecast_summary['stores']:,}")
cols[2].metric("SKUs", f"{forecast_summary['skus']:,}")
cols[3].metric("Forecast units", f"{forecast_summary['total_units']:,.1f}")

status = "OK" if gate["contracts_ok"] and gate["quarantine_share"] <= 0.02 else "Needs review"
st.subheader("Gate Status")
st.info(
    f"{status}: {gate['summary']} | "
    f"flagged={gate['flagged_share']:.1%} | quarantined={gate['quarantine_share']:.1%}"
)

left, right = st.columns(2)

with left:
    st.subheader("Quarantine Queue")
    queue = _table(gate["queue"])
    if queue.empty:
        st.success("No flagged or quarantined slices.")
    else:
        st.dataframe(queue, use_container_width=True, hide_index=True)

with right:
    st.subheader("Top Forecasted SKUs")
    top_skus = _table(forecast_summary["top_skus"])
    if top_skus.empty:
        st.write("No forecast rows available.")
    else:
        st.bar_chart(top_skus.set_index("sku")["units"])
        st.dataframe(top_skus, use_container_width=True, hide_index=True)

st.subheader("Over-Ordering Risk")
risks = _table(context["risks"])
if risks.empty:
    st.success("No over-ordering risk detected.")
else:
    st.dataframe(risks, use_container_width=True, hide_index=True)

with st.expander("Forecast Rows"):
    st.dataframe(forecast.head(250), use_container_width=True, hide_index=True)
