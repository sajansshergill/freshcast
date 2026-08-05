"""Freshness check.

A store that stopped reporting is the most dangerous kind of bad data: the
forecaster sees "zero demand" and tells the operator to stop ordering, so the
shelf goes empty. This check flags any store whose latest event for a feed is
older than the feed's SLA, measured against the run's as-of time.
"""
from __future__ import annotations

import pandas as pd

from quality.contracts import CheckResult


def freshness_check(
    feed: str,
    df: pd.DataFrame,
    contracts: dict,
    as_of: pd.Timestamp | None = None,
) -> dict[int, CheckResult]:
    """Return a per-store freshness CheckResult for one feed."""
    spec = contracts["feeds"][feed]
    sla = pd.Timedelta(hours=spec["freshness_sla_hours"])
    if as_of is None:
        as_of = df["ts"].max()

    latest = df.groupby("store_id")["ts"].max()
    results: dict[int, CheckResult] = {}
    for store_id, last_ts in latest.items():
        age = as_of - last_ts
        if age > sla:
            results[int(store_id)] = CheckResult(
                "freshness", "fail",
                f"store {store_id} last reported {age} ago (SLA {sla})",
                {"age_hours": round(age.total_seconds() / 3600, 1),
                 "sla_hours": spec["freshness_sla_hours"]},
            )
        else:
            results[int(store_id)] = CheckResult("freshness", "ok", "within SLA")
    return results