"""MCP server: expose FreshCast to LLMs as tool-use.

Lets an operator (or an agent) ask in plain language and get forecast-backed,
trust-aware answers. Three tools:

  * get_forecast(store_id, sku, horizon)
  * over_ordering_risk(store_id, week)
  * trust_status(store_id)          -> which of this store's feeds are quarantined

This maps directly to Guac's brief of exposing data and systems to LLMs via MCP,
and it puts the *trust* layer in front of the person making the ordering call.

Run:  python -m serving.mcp_server
Falls back to a plain callable registry if the `mcp` package isn't installed,
so the tool logic stays importable and testable without the server.
"""
from __future__ import annotations

from pathlib import Path

import pandas as pd

from quality.verdict import run_gate

DATA_DIR = Path("./data")


def _forecast() -> pd.DataFrame:
    fp = DATA_DIR / "forecast.parquet"
    return pd.read_parquet(fp) if fp.exists() else pd.DataFrame()


def _feed(name: str) -> pd.DataFrame:
    fp = DATA_DIR / f"{name}.parquet"
    return pd.read_parquet(fp) if fp.exists() else pd.DataFrame()


# ---- tool implementations (pure functions, unit-testable) -------------------

def get_forecast(store_id: int, sku: str | None = None, horizon: int = 7) -> dict:
    df = _forecast()
    if df.empty:
        return {"error": "no forecast available"}
    df = df[df["store_id"] == store_id]
    if sku:
        df = df[df["sku"] == sku]
    df = df.sort_values("date").head(horizon)
    return {"store_id": store_id, "rows": df.to_dict(orient="records")}


def over_ordering_risk(store_id: int, week: str | None = None) -> dict:
    fc = _forecast()
    inv = _feed("inventory")
    if fc.empty or inv.empty:
        return {"error": "missing forecast or inventory"}
    fc = fc[fc["store_id"] == store_id]
    latest = inv[inv["store_id"] == store_id].sort_values("ts").groupby("sku")["on_hand"].last()
    demand = fc.groupby("sku")["yhat"].sum()
    risk = [
        {"sku": sku, "on_hand": int(h), "forecast_demand": round(float(demand.get(sku, 0)), 1)}
        for sku, h in latest.items()
        if h > float(demand.get(sku, 0)) * 1.25
    ]
    risk.sort(key=lambda r: r["on_hand"] - r["forecast_demand"], reverse=True)
    return {"store_id": store_id, "at_risk": risk}


def trust_status(store_id: int) -> dict:
    """Which of this store's feeds are currently quarantined, and why."""
    feeds = {n: _feed(n) for n in ("transactions", "inventory", "deliveries", "shrink")}
    feeds = {k: v for k, v in feeds.items() if not v.empty}
    if not feeds:
        return {"error": "no feeds available"}
    report = run_gate(feeds)
    status = {
        feed: report.slice_status.get((feed, int(store_id)), "unknown")
        for feed in feeds
    }
    reasons = [
        c.reason for c in report.checks
        if c.status in ("warn", "fail") and str(store_id) in c.reason
    ]
    return {"store_id": store_id, "feed_status": status, "reasons": reasons[:10]}


TOOLS = {
    "get_forecast": get_forecast,
    "over_ordering_risk": over_ordering_risk,
    "trust_status": trust_status,
}


def build_server():  # pragma: no cover - requires mcp package + a running loop
    """Wrap the tools in a FastMCP server."""
    from mcp.server.fastmcp import FastMCP

    server = FastMCP("freshcast")
    server.tool()(get_forecast)
    server.tool()(over_ordering_risk)
    server.tool()(trust_status)
    return server


if __name__ == "__main__":  # pragma: no cover
    build_server().run()