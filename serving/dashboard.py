"""Operator dashboard for FreshCast.

The dashboard is intentionally dependency-light: FastAPI serves the HTML, while
this module builds the data context from the same local parquet outputs used by
the API and Dagster assets.
"""
from __future__ import annotations

from html import escape
from pathlib import Path
from typing import Any

import pandas as pd

from quality.verdict import GateReport, run_gate
from schema import FEEDS

DATA_DIR = Path("./data")


def _read_parquet(path: Path) -> pd.DataFrame:
    return pd.read_parquet(path) if path.exists() else pd.DataFrame()


def _load_feeds(data_dir: Path) -> dict[str, pd.DataFrame]:
    return {
        feed: df
        for feed in FEEDS
        if not (df := _read_parquet(data_dir / f"{feed}.parquet")).empty
    }


def _split_baseline(feeds: dict[str, pd.DataFrame], q: float = 0.6) -> tuple[dict, dict]:
    baseline, current = {}, {}
    for name, df in feeds.items():
        if "ts" not in df.columns or df.empty:
            continue
        cut = df["ts"].quantile(q)
        baseline[name] = df[df["ts"] <= cut].reset_index(drop=True)
        current[name] = df[df["ts"] > cut].reset_index(drop=True)
    return baseline, current


def _gate_context(feeds: dict[str, pd.DataFrame]) -> tuple[GateReport | None, list[dict]]:
    if not feeds:
        return None, []
    baseline, current = _split_baseline(feeds)
    report = run_gate(current, baseline=baseline)
    queue = [
        {
            "feed": feed,
            "store_id": store_id,
            "status": report.slice_status[(feed, store_id)],
            "score": round(report.slice_scores[(feed, store_id)], 3),
        }
        for feed, store_id in sorted(
            report.warned + report.quarantined,
            key=lambda item: (report.slice_status[item], item[0], item[1]),
        )
    ]
    return report, queue


def _forecast_context(forecast: pd.DataFrame) -> dict[str, Any]:
    if forecast.empty:
        return {
            "rows": 0,
            "stores": 0,
            "skus": 0,
            "models": [],
            "total_units": 0.0,
            "top_skus": [],
        }

    top_skus = (
        forecast.groupby("sku", as_index=False)["yhat"]
        .sum()
        .sort_values("yhat", ascending=False)
        .head(8)
    )
    return {
        "rows": int(len(forecast)),
        "stores": int(forecast["store_id"].nunique()),
        "skus": int(forecast["sku"].nunique()),
        "models": sorted(str(model) for model in forecast["model"].dropna().unique()),
        "total_units": round(float(forecast["yhat"].sum()), 1),
        "top_skus": [
            {"sku": str(row.sku), "units": round(float(row.yhat), 1)}
            for row in top_skus.itertuples(index=False)
        ],
    }


def _risk_context(forecast: pd.DataFrame, inventory: pd.DataFrame) -> list[dict]:
    if forecast.empty or inventory.empty:
        return []

    latest_inventory = (
        inventory.sort_values("ts")
        .groupby(["store_id", "sku"], as_index=False)["on_hand"]
        .last()
    )
    demand = forecast.groupby(["store_id", "sku"], as_index=False)["yhat"].sum()
    joined = latest_inventory.merge(demand, on=["store_id", "sku"], how="left").fillna({"yhat": 0})
    joined["excess"] = joined["on_hand"] - joined["yhat"]
    joined = joined[joined["on_hand"] > joined["yhat"] * 1.25]
    joined = joined.sort_values("excess", ascending=False).head(10)
    return [
        {
            "store_id": int(row.store_id),
            "sku": str(row.sku),
            "on_hand": int(row.on_hand),
            "forecast_demand": round(float(row.yhat), 1),
            "excess": round(float(row.excess), 1),
        }
        for row in joined.itertuples(index=False)
    ]


def build_dashboard_context_from_frames(
    forecast: pd.DataFrame,
    feeds: dict[str, pd.DataFrame],
    data_label: str = "in-memory demo data",
) -> dict[str, Any]:
    """Return the serializable state rendered by any FreshCast dashboard."""
    report, queue = _gate_context(feeds)

    return {
        "data_dir": data_label,
        "forecast": _forecast_context(forecast),
        "gate": {
            "available": report is not None,
            "summary": report.summary() if report else "no feed data available",
            "contracts_ok": bool(report.contracts_ok) if report else False,
            "quarantine_share": round(report.quarantine_share, 4) if report else 0.0,
            "flagged_share": round(report.flagged_share, 4) if report else 0.0,
            "queue": queue,
        },
        "risks": _risk_context(forecast, feeds.get("inventory", pd.DataFrame())),
    }


def build_dashboard_context(data_dir: str | Path = DATA_DIR) -> dict[str, Any]:
    """Return dashboard state from local parquet outputs."""
    data_dir = Path(data_dir)
    forecast = _read_parquet(data_dir / "forecast.parquet")
    feeds = _load_feeds(data_dir)
    return build_dashboard_context_from_frames(forecast, feeds, str(data_dir))


def _metric(label: str, value: Any) -> str:
    return f"""
    <section class="card metric">
      <span>{escape(label)}</span>
      <strong>{escape(str(value))}</strong>
    </section>
    """


def _rows(rows: list[dict], columns: list[str]) -> str:
    if not rows:
        return "<tr><td colspan=\"99\" class=\"empty\">No rows yet</td></tr>"
    body = []
    for row in rows:
        body.append(
            "<tr>"
            + "".join(f"<td>{escape(str(row.get(column, '')))}</td>" for column in columns)
            + "</tr>"
        )
    return "\n".join(body)


def render_dashboard_html(context: dict[str, Any]) -> str:
    """Render a complete HTML dashboard."""
    forecast = context["forecast"]
    gate = context["gate"]
    status_class = "ok" if gate["contracts_ok"] and gate["quarantine_share"] <= 0.02 else "warn"
    models = ", ".join(forecast["models"]) if forecast["models"] else "none"

    top_skus = _rows(forecast["top_skus"], ["sku", "units"])
    queue = _rows(gate["queue"], ["feed", "store_id", "status", "score"])
    risks = _rows(context["risks"], ["store_id", "sku", "on_hand", "forecast_demand", "excess"])

    return f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>FreshCast Dashboard</title>
  <style>
    :root {{ color-scheme: light; font-family: Inter, ui-sans-serif, system-ui, sans-serif; }}
    body {{ margin: 0; background: #f7f8f3; color: #18251c; }}
    header {{ padding: 32px 40px; background: #183822; color: white; }}
    header p {{ margin: 8px 0 0; color: #cfe3d2; }}
    main {{ padding: 28px 40px 48px; }}
    .grid {{ display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 16px; }}
    .card {{ background: white; border: 1px solid #dfe6dc; border-radius: 16px; padding: 18px; box-shadow: 0 6px 20px rgba(24, 56, 34, 0.06); }}
    .metric span {{ display: block; color: #607066; font-size: 13px; margin-bottom: 8px; }}
    .metric strong {{ display: block; font-size: 28px; letter-spacing: -0.03em; }}
    .panel {{ margin-top: 18px; }}
    .panel h2 {{ margin: 0 0 12px; font-size: 18px; }}
    .status {{ display: inline-flex; align-items: center; gap: 8px; border-radius: 999px; padding: 6px 10px; font-weight: 700; }}
    .status.ok {{ background: #dff4e5; color: #14532d; }}
    .status.warn {{ background: #fff1cf; color: #7a4a00; }}
    table {{ width: 100%; border-collapse: collapse; font-size: 14px; }}
    th, td {{ border-bottom: 1px solid #edf1ea; padding: 10px 8px; text-align: left; }}
    th {{ color: #607066; font-size: 12px; text-transform: uppercase; letter-spacing: 0.05em; }}
    .empty {{ color: #7a857d; text-align: center; padding: 22px; }}
    .two {{ display: grid; grid-template-columns: 1fr 1fr; gap: 16px; }}
    @media (max-width: 900px) {{ .grid, .two {{ grid-template-columns: 1fr; }} main, header {{ padding-left: 20px; padding-right: 20px; }} }}
  </style>
</head>
<body>
  <header>
    <h1>FreshCast Operator Dashboard</h1>
    <p>Forecast health, quarantine queue, and over-ordering risk from <code>{escape(context["data_dir"])}</code>.</p>
  </header>
  <main>
    <section class="grid">
      {_metric("Forecast rows", forecast["rows"])}
      {_metric("Stores", forecast["stores"])}
      {_metric("SKUs", forecast["skus"])}
      {_metric("Forecast units", forecast["total_units"])}
    </section>

    <section class="card panel">
      <h2>Gate Status</h2>
      <p><span class="status {status_class}">{escape(gate["summary"])}</span></p>
      <p>Flagged share: {gate["flagged_share"]:.1%} | Quarantine share: {gate["quarantine_share"]:.1%} | Models: {escape(models)}</p>
    </section>

    <section class="two">
      <section class="card panel">
        <h2>Quarantine Queue</h2>
        <table>
          <thead><tr><th>Feed</th><th>Store</th><th>Status</th><th>Score</th></tr></thead>
          <tbody>{queue}</tbody>
        </table>
      </section>
      <section class="card panel">
        <h2>Top Forecasted SKUs</h2>
        <table>
          <thead><tr><th>SKU</th><th>Units</th></tr></thead>
          <tbody>{top_skus}</tbody>
        </table>
      </section>
    </section>

    <section class="card panel">
      <h2>Over-Ordering Risk</h2>
      <table>
        <thead><tr><th>Store</th><th>SKU</th><th>On hand</th><th>Forecast demand</th><th>Excess</th></tr></thead>
        <tbody>{risks}</tbody>
      </table>
    </section>
  </main>
</body>
</html>"""
