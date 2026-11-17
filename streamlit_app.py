"""Streamlit deployment entrypoint for FreshCast.

Streamlit Cloud auto-detects this file at the repository root. The app builds a
small demo run in memory so the dashboard works even when no local parquet files
exist on the deployment host.

Console edition: global sidebar filters that live-update every view, KPI cards
with deltas, Plotly animated charts (animation_frame) and a genuine 3D demand
space (Scatter3d + surface). All data comes from the project's own pipeline —
generator -> features -> forecast -> forecast gate — run deterministically
in memory, so no live data or credentials are needed.
"""
from __future__ import annotations

import os

os.environ.setdefault("LOKY_MAX_CPU_COUNT", "2")
os.environ.setdefault("MPLCONFIGDIR", "/tmp/matplotlib")

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from features.build_features import build as build_features
from forecast import lgbm
from generator import emit, faults
from schema import SKUS
from serving.dashboard import build_dashboard_context_from_frames

FAULT_OPTIONS = {
    "Clean run": None,
    "Freshness drop": "freshness_drop",
    "Schema drift": "schema_drift",
    "Promo mislabel": "promo_mislabel",
    "Volume spike": "volume_spike",
}

# SKU catalog metadata from the project's own schema (sku -> category / price).
SKU_CATEGORY = {sku: category for sku, _price, category in SKUS}
SKU_PRICE = {sku: price for sku, price, _category in SKUS}

_FORECAST_COLUMNS = ["store_id", "sku", "date", "yhat", "y_true", "model"]
_FEATURE_COLUMNS = [
    "store_id", "sku", "date", "units", "promo_rate",
    "dow", "is_weekend", "week", "month",
    "lag_1", "lag_7", "roll_7", "roll_28",
]


@st.cache_data(show_spinner="Running FreshCast demo pipeline...")
def run_demo(stores: int, days: int, seed: int, fault_name: str | None) -> tuple[dict, pd.DataFrame, pd.DataFrame, str | None]:
    feeds = emit.generate(stores=stores, days=days, seed=seed)
    if fault_name:
        feeds = faults.apply(fault_name, feeds, seed=seed)

    # The feature/forecast path consumes the transactions feed. A schema-drift
    # fault breaks that feed's shape on purpose — the gate's job is to catch
    # exactly that — so a broken feature build quarantines the forecast
    # (empty frame + the gate verdict below) instead of crashing the console.
    pipeline_error: str | None = None
    try:
        features = build_features(feeds["transactions"], use_dask=False)
        forecast = lgbm.fit_predict(features)
    except Exception as exc:  # gate still runs and reports the failure
        pipeline_error = f"{type(exc).__name__}: {exc}"
        features = pd.DataFrame(columns=_FEATURE_COLUMNS)
        forecast = pd.DataFrame(columns=_FORECAST_COLUMNS)

    if not forecast.empty:
        forecast = forecast.copy()
        forecast["date"] = pd.to_datetime(forecast["date"])
        forecast["category"] = forecast["sku"].map(SKU_CATEGORY)
    if not features.empty:
        features = features.copy()
        features["date"] = pd.to_datetime(features["date"])
        features["category"] = features["sku"].map(SKU_CATEGORY)

    label = f"{stores} stores, {days} days" + (f", fault={fault_name}" if fault_name else ", clean")
    context = build_dashboard_context_from_frames(forecast, feeds, label)
    return context, forecast, features, pipeline_error


def _table(rows: list[dict]) -> pd.DataFrame:
    return pd.DataFrame(rows)


st.set_page_config(page_title="FreshCast Dashboard", page_icon="🥑", layout="wide")

# ----------------------------------------------------------------------------
# Custom CSS — dark glass / gradient console styling
# ----------------------------------------------------------------------------
st.markdown(
    """
    <style>
    .stApp {
        background: radial-gradient(1200px 600px at 15% -10%, #14532d 0%, transparent 55%),
                    radial-gradient(1000px 500px at 90% 0%, #3f6212 0%, transparent 50%),
                    #0e1117;
    }
    .fc-hero {
        padding: 1.1rem 1.4rem; border-radius: 16px; margin-bottom: 0.6rem;
        background: linear-gradient(120deg, rgba(20,83,45,.55), rgba(101,163,13,.40));
        border: 1px solid rgba(134,239,172,.35);
        box-shadow: 0 8px 32px rgba(0,0,0,.45);
    }
    .fc-hero h1 {
        margin: 0; font-size: 2.1rem; letter-spacing: .5px;
        background: linear-gradient(90deg,#bbf7d0,#fde68a,#86efac);
        -webkit-background-clip: text; -webkit-text-fill-color: transparent;
    }
    .fc-hero p { margin: .25rem 0 0 0; color: #cfd8e3; font-size: .95rem; }
    div[data-testid="stMetric"] {
        background: rgba(22,27,34,.85); border: 1px solid rgba(74,222,128,.35);
        border-radius: 12px; padding: .6rem .8rem;
        box-shadow: 0 4px 18px rgba(0,0,0,.35);
    }
    div[data-testid="stMetric"]:hover { border-color: rgba(253,230,138,.7); }
    .stTabs [data-baseweb="tab-list"] { gap: 6px; }
    .stTabs [data-baseweb="tab"] {
        background: rgba(22,27,34,.8); border-radius: 10px 10px 0 0; padding: 6px 14px;
    }
    section[data-testid="stSidebar"] { background: rgba(14,17,23,.92); }
    </style>
    <div class="fc-hero">
      <h1>🥑 FreshCast — 3D Forecast &amp; Trust Console</h1>
      <p>Grocery demand forecasting that refuses to forecast on bad data.
         Press play on the animated demand charts, drag the 3D demand space,
         and slice every view from the sidebar — the forecast gate quarantines
         any slice whose data can&rsquo;t be trusted.</p>
    </div>
    """,
    unsafe_allow_html=True,
)

# ----------------------------------------------------------------------------
# Sidebar — demo run controls (original) + global live filters
# ----------------------------------------------------------------------------
with st.sidebar:
    st.header("Demo Run")
    stores = st.slider("Stores", 5, 100, 20, step=5)
    days = st.slider("History days", 14, 90, 45, step=1)
    seed = st.number_input("Seed", min_value=1, max_value=9999, value=7)
    fault_label = st.selectbox("Fault scenario", list(FAULT_OPTIONS))
    st.caption("The app generates synthetic feeds and runs the gate/model path in memory.")

context, forecast, features, pipeline_error = run_demo(
    stores, days, int(seed), FAULT_OPTIONS[fault_label]
)
gate = context["gate"]
forecast_summary = context["forecast"]

with st.sidebar:
    st.header("🎛️ Live filters")
    if features.empty and forecast.empty:
        st.info("No demand data in this run — the gate quarantined it. See the Forecast gate tab.")
        f_forecast, f_features = forecast, features
        sel_stores: list[int] = []
    else:
        horizon = features if not features.empty else forecast
        dmin, dmax = horizon["date"].min(), horizon["date"].max()
        picked = st.date_input(
            "Date range", value=(dmin.date(), dmax.date()),
            min_value=dmin.date(), max_value=dmax.date(),
        )
        if isinstance(picked, (list, tuple)) and len(picked) == 2:
            start, end = pd.Timestamp(picked[0]), pd.Timestamp(picked[1])
        else:  # single date picked mid-interaction
            start, end = dmin, dmax
        all_categories = sorted(set(SKU_CATEGORY.values()))
        sel_categories = st.multiselect("Categories", all_categories, default=all_categories)
        all_skus = sorted(SKU_CATEGORY)
        sel_skus = st.multiselect(
            "SKUs (empty = all)", all_skus, default=[], placeholder="All SKUs"
        )
        all_stores = sorted(
            set(forecast["store_id"].unique()) | set(features["store_id"].unique())
        ) if not forecast.empty or not features.empty else []
        sel_stores = st.multiselect(
            "Stores (empty = all)", all_stores, default=[], placeholder="All stores"
        )
        min_yhat = st.slider("Min daily forecast (units)", 0.0, 30.0, 0.0, 1.0)

        def _apply(df: pd.DataFrame, *, is_forecast: bool) -> pd.DataFrame:
            if df.empty:
                return df
            out = df[(df["date"] >= start) & (df["date"] <= end)]
            if sel_categories:
                out = out[out["category"].isin(sel_categories)]
            if sel_skus:
                out = out[out["sku"].isin(sel_skus)]
            if sel_stores:
                out = out[out["store_id"].isin(sel_stores)]
            if is_forecast and min_yhat > 0:
                out = out[out["yhat"] >= min_yhat]
            return out

        f_forecast = _apply(forecast, is_forecast=True)
        f_features = _apply(features, is_forecast=False)
    st.caption(
        f"Live view: {len(f_forecast):,} of {len(forecast):,} forecast rows · "
        f"{len(f_features):,} of {len(features):,} demand rows"
    )

# ----------------------------------------------------------------------------
# KPI row — with deltas against the actuals / the full run
# ----------------------------------------------------------------------------
if not f_forecast.empty:
    total_units = float(f_forecast["yhat"].sum())
    scored = f_forecast.dropna(subset=["y_true"])
    if not scored.empty and float(scored["y_true"].sum()) > 0:
        actual_units = float(scored["y_true"].sum())
        wape = float(np.abs(scored["y_true"] - scored["yhat"]).sum() / np.abs(scored["y_true"]).sum())
        units_delta = f"{total_units - actual_units:+,.0f} vs actual demand"
        wape_text, wape_delta = f"{wape:.1%}", str(f_forecast["model"].iloc[0])
    else:
        units_delta, wape_text, wape_delta = None, "—", "no scored rows in view"
    top_sku_row = f_forecast.groupby("sku")["yhat"].sum().sort_values(ascending=False)
    cols = st.columns(5)
    cols[0].metric("Forecast units", f"{total_units:,.1f}", delta=units_delta)
    cols[1].metric("Forecast WAPE", wape_text, delta=wape_delta)
    cols[2].metric(
        "Stores in view", f"{f_forecast['store_id'].nunique():,}",
        delta=f"{len(f_forecast):,} forecast rows",
    )
    cols[3].metric(
        "SKUs in view", f"{f_forecast['sku'].nunique():,}",
        delta=f"top: {top_sku_row.index[0]}" if len(top_sku_row) else None,
    )
    cols[4].metric(
        "Quarantine share", f"{gate['quarantine_share']:.1%}",
        delta=f"{gate['flagged_share']:.1%} flagged · {len(gate['queue'])} slices queued",
    )
else:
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
if pipeline_error:
    st.warning(
        "Forecast quarantined for this run: the feature build could not consume "
        f"the transactions feed ({pipeline_error}). The gate verdict above is the "
        "product working as designed — no forecast ships on a broken feed."
    )

tab_overview, tab_anim, tab_3d, tab_gate, tab_risk, tab_history = st.tabs(
    [
        "📈 Forecast overview",
        "🎬 Animated demand",
        "🧊 3D demand space",
        "🛡️ Forecast gate",
        "⚠️ Over-ordering risk",
        "🗂️ Demand history",
    ]
)

with tab_overview:
    st.subheader("Forecast vs actual — daily units in view")
    if f_forecast.empty:
        st.info("No forecast rows in the current filter (or the run was quarantined).")
    else:
        daily = (
            f_forecast.groupby("date", as_index=False)
            .agg(yhat=("yhat", "sum"), y_true=("y_true", "sum"))
            .sort_values("date")
        )
        fig = go.Figure()
        fig.add_trace(go.Scatter(x=daily["date"], y=daily["yhat"], mode="lines+markers", name="Forecast"))
        if daily["y_true"].notna().any():
            fig.add_trace(go.Scatter(x=daily["date"], y=daily["y_true"], mode="lines+markers", name="Actual"))
        fig.update_layout(
            template="plotly_dark", paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
            xaxis_title="Date", yaxis_title="Units", legend=dict(orientation="h"),
        )
        st.plotly_chart(fig, width="stretch")

        left, right = st.columns(2)
        with left:
            st.subheader("Top Forecasted SKUs")
            top_skus = _table(forecast_summary["top_skus"])
            # Recompute against the filtered view so the chart follows the sidebar.
            top_f = (
                f_forecast.groupby(["sku", "category"], as_index=False)["yhat"]
                .sum().sort_values("yhat", ascending=True).tail(8)
            )
            fig_t = px.bar(
                top_f, x="yhat", y="sku", orientation="h", color="category",
                labels={"yhat": "Forecast units", "sku": "SKU"},
                template="plotly_dark",
            )
            fig_t.update_layout(paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)")
            st.plotly_chart(fig_t, width="stretch")
            if top_skus.empty:
                st.write("No forecast rows available.")
            else:
                st.dataframe(top_skus, use_container_width=True, hide_index=True)
        with right:
            st.subheader("Forecast rows (first 250 in view)")
            st.dataframe(f_forecast.head(250), use_container_width=True, hide_index=True)

with tab_anim:
    st.subheader("Press play — daily demand by category, evolving day by day")
    if f_features.empty:
        st.info("No demand history in the current filter (or the run was quarantined).")
    else:
        daily_cat = (
            f_features.groupby(["date", "category"], as_index=False)["units"].sum()
            .sort_values(["date", "category"])
        )
        daily_cat["frame"] = daily_cat["date"].dt.strftime("%Y-%m-%d")
        lim = float(daily_cat["units"].max()) or 1.0
        fig_a = px.bar(
            daily_cat, x="category", y="units", color="category",
            animation_frame="frame", range_y=[0, lim * 1.15],
            labels={"units": "Units sold", "category": "Category"},
            template="plotly_dark", title="Daily demand by category — animated",
        )
        fig_a.update_layout(paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)")
        if fig_a.layout.updatemenus:
            fig_a.layout.updatemenus[0].buttons[0].args[1]["frame"]["duration"] = 300
        st.plotly_chart(fig_a, width="stretch")

        st.subheader("Cumulative forecast race — by SKU")
        if f_forecast.empty:
            st.info("No forecast rows in the current filter for the race.")
        else:
            race = (
                f_forecast.groupby(["date", "sku"], as_index=False)["yhat"].sum()
                .sort_values(["sku", "date"])
            )
            race["cum_units"] = race.groupby("sku")["yhat"].cumsum()
            race["frame"] = race["date"].dt.strftime("%Y-%m-%d")
            fig_c = px.line(
                race.sort_values(["date", "sku"]), x="date", y="cum_units", color="sku",
                animation_frame="frame",
                labels={"cum_units": "Cumulative forecast units", "date": "Date"},
                template="plotly_dark", title="Cumulative forecast by SKU — animated",
            )
            fig_c.update_layout(paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)")
            if fig_c.layout.updatemenus:
                fig_c.layout.updatemenus[0].buttons[0].args[1]["frame"]["duration"] = 350
            st.plotly_chart(fig_c, width="stretch")
    st.caption("Animations are native Plotly `animation_frame` charts — hit ▶ Play on each chart.")

with tab_3d:
    st.subheader("🧊 3D demand space — drag to rotate, scroll to zoom")
    if f_forecast.empty:
        st.info("No forecast rows in the current filter (or the run was quarantined).")
    else:
        d3 = f_forecast.copy()
        d3["size"] = np.clip(d3["yhat"].abs(), 1, None)
        fig3 = px.scatter_3d(
            d3.sort_values("date"),
            x="date", y="store_id", z="yhat",
            color="category", size="size", size_max=14, opacity=0.85,
            hover_data=["sku"],
            labels={"date": "Date", "store_id": "Store", "yhat": "Forecast units"},
            template="plotly_dark",
            title="Every forecast as a point in date × store × units space",
        )
        fig3.update_layout(
            paper_bgcolor="rgba(0,0,0,0)",
            scene=dict(
                xaxis=dict(backgroundcolor="rgba(20,24,32,.9)"),
                yaxis=dict(backgroundcolor="rgba(20,24,32,.9)"),
                zaxis=dict(backgroundcolor="rgba(20,24,32,.9)"),
            ),
            margin=dict(l=0, r=0, t=40, b=0),
        )
        st.plotly_chart(fig3, width="stretch")

        st.subheader("Forecast surface — SKU × date terrain")
        surf = (
            f_forecast.pivot_table(index="date", columns="sku", values="yhat", aggfunc="sum")
            .sort_index().fillna(0.0)
        )
        if surf.shape[0] > 2 and surf.shape[1] > 1:
            z = surf.to_numpy()
            fig_s = go.Figure(
                data=[
                    go.Surface(
                        z=z,
                        x=[d.strftime("%Y-%m-%d") for d in surf.index],
                        y=list(surf.columns),
                        colorscale="YlGn",
                        colorbar=dict(title="Forecast units"),
                    )
                ]
            )
            fig_s.update_layout(
                template="plotly_dark",
                paper_bgcolor="rgba(0,0,0,0)",
                scene=dict(
                    xaxis_title="Date", yaxis_title="SKU", zaxis_title="Forecast units",
                    camera=dict(eye=dict(x=1.5, y=-1.4, z=0.9)),
                ),
                margin=dict(l=0, r=0, t=10, b=0),
            )
            st.plotly_chart(fig_s, width="stretch")
        else:
            st.info("Not enough SKU/date coverage in the current filter for a surface.")

with tab_gate:
    st.subheader("Quarantine Queue")
    queue = _table(gate["queue"])
    if not queue.empty and sel_stores:
        queue = queue[queue["store_id"].isin(sel_stores)]
    if queue.empty:
        st.success("No flagged or quarantined slices.")
    else:
        fig_q = px.bar(
            queue.sort_values("score"),
            x="score", y="store_id", orientation="h", color="status",
            facet_col="feed",
            labels={"score": "Trust score", "store_id": "Store"},
            template="plotly_dark",
            title="Trust score by flagged slice (feed × store)",
        )
        fig_q.update_layout(paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)")
        st.plotly_chart(fig_q, width="stretch")
        st.dataframe(queue, use_container_width=True, hide_index=True)
    st.caption(
        "Trust score = mean of contract, freshness, volume and drift check scores "
        "per (feed, store) slice. Below the quarantine threshold the slice's "
        "forecast is held back, not shipped."
    )

with tab_risk:
    st.subheader("Over-Ordering Risk")
    risks = _table(context["risks"])
    if not risks.empty:
        if sel_stores:
            risks = risks[risks["store_id"].isin(sel_stores)]
        if sel_skus:
            risks = risks[risks["sku"].isin(sel_skus)]
        elif sel_categories:
            risks = risks[risks["sku"].map(SKU_CATEGORY).isin(sel_categories)]
    if risks.empty:
        st.success("No over-ordering risk detected.")
    else:
        chart = risks.copy()
        chart["slice"] = chart["store_id"].astype(str) + " · " + chart["sku"]
        fig_r = px.bar(
            chart.sort_values("excess"), x="excess", y="slice", orientation="h",
            labels={"excess": "Excess units (on hand − forecast demand)", "slice": "Store · SKU"},
            template="plotly_dark",
        )
        fig_r.update_layout(paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)")
        st.plotly_chart(fig_r, width="stretch")
        st.dataframe(risks, use_container_width=True, hide_index=True)

with tab_history:
    st.subheader("Demand history — units by category")
    if f_features.empty:
        st.info("No demand history in the current filter (or the run was quarantined).")
    else:
        area = (
            f_features.groupby(["date", "category"], as_index=False)["units"].sum()
            .sort_values("date")
        )
        fig_h = px.area(
            area, x="date", y="units", color="category",
            labels={"date": "Date", "units": "Units sold"},
            template="plotly_dark",
        )
        fig_h.update_layout(paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)")
        st.plotly_chart(fig_h, width="stretch")

        st.subheader("Promo rate vs demand")
        fig_p = px.scatter(
            f_features, x="promo_rate", y="units", color="category",
            hover_data=["sku", "store_id", "date"],
            labels={"promo_rate": "Promo rate", "units": "Units"},
            template="plotly_dark", opacity=0.6,
        )
        fig_p.update_layout(paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)")
        st.plotly_chart(fig_p, width="stretch")
        with st.expander("Feature rows (first 250 in view)"):
            st.dataframe(f_features.head(250), use_container_width=True, hide_index=True)
