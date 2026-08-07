"""Dagster asset graph.

The lifecycle expressed as assets: raw feeds -> features -> the forecast gate
(an asset check) -> forecast. The gate is wired as a *blocking* asset check on
the features asset, so a run that fails quality can't silently produce a
forecast -- Dagster surfaces it and downstream assets see the quarantine.

Runs locally with `dagster dev`. Reads parquet from ./data by default; in
production the ingest assets read from Pub/Sub and land in BigQuery.
"""
from __future__ import annotations

from pathlib import Path

import pandas as pd

try:
    from dagster import (
        AssetCheckResult,
        AssetCheckSeverity,
        Definitions,
        MaterializeResult,
        ScheduleDefinition,
        asset,
        asset_check,
        define_asset_job,
    )

    _HAS_DAGSTER = True
except Exception:  # pragma: no cover - keeps import safe without dagster
    _HAS_DAGSTER = False

from features.build_features import build as build_features
from forecast import lgbm
from quality.verdict import run_gate

DATA_DIR = Path("./data")


def _read(feed: str) -> pd.DataFrame:
    return pd.read_parquet(DATA_DIR / f"{feed}.parquet")


if _HAS_DAGSTER:

    @asset(description="Raw transactions landed from Pub/Sub (parquet locally).")
    def raw_transactions() -> pd.DataFrame:
        return _read("transactions")

    @asset(description="Raw inventory snapshots.")
    def raw_inventory() -> pd.DataFrame:
        return _read("inventory")

    @asset(description="Store/sku/day demand with calendar, lag, and rolling features.")
    def features(raw_transactions: pd.DataFrame) -> pd.DataFrame:
        return build_features(raw_transactions)

    @asset_check(
        asset=features,
        blocking=True,
        description="Forecast gate: contracts, freshness, volume, drift -> trust verdict.",
    )
    def forecast_gate(raw_transactions: pd.DataFrame, raw_inventory: pd.DataFrame):
        feeds = {"transactions": raw_transactions, "inventory": raw_inventory}
        # Use the front 60% of history as the drift/volume baseline.
        baseline = {}
        for name, df in feeds.items():
            cut = df["ts"].quantile(0.6)
            baseline[name] = df[df["ts"] <= cut]
            feeds[name] = df[df["ts"] > cut]
        report = run_gate(feeds, baseline=baseline)
        passed = report.contracts_ok and report.quarantine_share <= 0.10
        return AssetCheckResult(
            passed=passed,
            severity=AssetCheckSeverity.ERROR if not passed else AssetCheckSeverity.WARN,
            description=report.summary(),
            metadata={
                "quarantined_slices": len(report.quarantined),
                "quarantine_share": round(report.quarantine_share, 4),
                "contracts_ok": report.contracts_ok,
            },
        )

    @asset(description="Next-day demand forecast per store/sku (post-gate).")
    def forecast(features: pd.DataFrame) -> MaterializeResult:
        preds = lgbm.fit_predict(features)
        preds.to_parquet(DATA_DIR / "forecast.parquet", index=False)
        scored = preds.dropna(subset=["y_true"]) if "y_true" in preds else preds.iloc[0:0]
        meta = {"rows": len(preds), "model": str(preds["model"].iloc[0]) if len(preds) else "none"}
        if len(scored):
            meta["wape"] = round(lgbm.wape(scored["y_true"], scored["yhat"]), 4)
        return MaterializeResult(metadata=meta)

    daily_job = define_asset_job("freshcast_daily", selection="*")

    defs = Definitions(
        assets=[raw_transactions, raw_inventory, features, forecast],
        asset_checks=[forecast_gate],
        jobs=[daily_job],
        schedules=[
            ScheduleDefinition(job=daily_job, cron_schedule="0 */4 * * *")  # every 4h
        ],
    )