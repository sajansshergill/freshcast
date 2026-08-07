"""FastAPI serving layer.

Exposes the post-gate forecasts and the trust status to the application layer.
Reads the forecast parquet the Dagster `forecast` asset writes; in production
this queries the BigQuery mart / Postgres serving table.
"""
from __future__ import annotations

from pathlib import Path

import pandas as pd

try:
    from fastapi import FastAPI, HTTPException, Query
    from fastapi.responses import HTMLResponse
except Exception:  # pragma: no cover
    FastAPI = None
    HTMLResponse = None

from serving.dashboard import build_dashboard_context, render_dashboard_html

DATA_DIR = Path("./data")


def _load_forecast() -> pd.DataFrame:
    fp = DATA_DIR / "forecast.parquet"
    if not fp.exists():
        return pd.DataFrame(columns=["store_id", "sku", "date", "yhat", "model"])
    return pd.read_parquet(fp)


if FastAPI is not None:
    app = FastAPI(title="FreshCast API", version="1.0.0")

    @app.get("/health")
    def health():
        return {"status": "ok"}

    @app.get("/dashboard", response_class=HTMLResponse)
    def dashboard():
        """Operator dashboard for forecast health and quarantine review."""
        return render_dashboard_html(build_dashboard_context(DATA_DIR))

    @app.get("/dashboard.json")
    def dashboard_json():
        """Machine-readable dashboard context."""
        return build_dashboard_context(DATA_DIR)

    @app.get("/forecast")
    def get_forecast(
        store_id: int = Query(..., ge=1),
        sku: str | None = None,
        horizon: int = Query(7, ge=1, le=28),
    ):
        """Forecast for a store, optionally filtered to one SKU."""
        df = _load_forecast()
        df = df[df["store_id"] == store_id]
        if sku:
            df = df[df["sku"] == sku]
        if df.empty:
            raise HTTPException(404, "no forecast for that store/sku")
        df = df.sort_values("date").head(horizon)
        return {"store_id": store_id, "forecast": df.to_dict(orient="records")}

    @app.get("/over_ordering_risk")
    def over_ordering_risk(store_id: int = Query(..., ge=1), week: str | None = None):
        """SKUs whose recent inbound (deliveries + on-hand) exceeds forecast demand.

        A first cut of Guac's core question: where is this store about to
        over-order and create waste?
        """
        fc = _load_forecast()
        fc = fc[fc["store_id"] == store_id]
        if fc.empty:
            raise HTTPException(404, "no forecast for that store")
        inv_fp = DATA_DIR / "inventory.parquet"
        risk = []
        if inv_fp.exists():
            inv = pd.read_parquet(inv_fp)
            latest = (
                inv[inv["store_id"] == store_id]
                .sort_values("ts")
                .groupby("sku")["on_hand"]
                .last()
            )
            demand = fc.groupby("sku")["yhat"].sum()
            for sku, on_hand in latest.items():
                d = float(demand.get(sku, 0.0))
                if on_hand > d * 1.25:  # >25% more stock than forecast demand
                    risk.append(
                        {"sku": sku, "on_hand": int(on_hand),
                         "forecast_demand": round(d, 1),
                         "excess": round(on_hand - d, 1)}
                    )
        risk.sort(key=lambda r: r["excess"], reverse=True)
        return {"store_id": store_id, "over_ordering_risk": risk}