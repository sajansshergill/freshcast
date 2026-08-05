"""Deliberate data faults.

Each function corrupts a set of clean feeds the way a real integration breaks,
so we can prove the forecast gate quarantines the damage instead of forecasting
through it. These are the fixtures CI runs the gate against.
"""
from __future__ import annotations

import numpy as np
import pandas as pd


def freshness_drop(
    feeds: dict[str, pd.DataFrame],
    seed: int = 7,
    stores: int | None = None,
    silent_hours: int = 48,
) -> dict[str, pd.DataFrame]:
    """Make some stores go dark: drop their most recent `silent_hours` of data.

    Simulates a store whose POS integration stopped pushing events.
    """
    rng = np.random.default_rng(seed)
    out = {k: v.copy() for k, v in feeds.items()}
    tx = out["transactions"]
    all_stores = sorted(tx["store_id"].unique())
    n = stores if stores is not None else max(1, len(all_stores) // 5)
    dark = set(rng.choice(all_stores, size=min(n, len(all_stores)), replace=False))
    cutoff = tx["ts"].max() - pd.Timedelta(hours=silent_hours)

    for name, df in out.items():
        if "store_id" not in df.columns:
            continue
        mask = df["store_id"].isin(dark) & (df["ts"] > cutoff)
        out[name] = df.loc[~mask].reset_index(drop=True)
    out["_dark_stores"] = pd.DataFrame({"store_id": sorted(dark)})
    return out


def schema_drift(feeds: dict[str, pd.DataFrame], seed: int = 7, **_) -> dict[str, pd.DataFrame]:
    """Silently change the transactions schema: rename a column and retype another.

    Simulates an upstream API version bump nobody told us about.
    """
    out = {k: v.copy() for k, v in feeds.items()}
    tx = out["transactions"]
    # 'units' arrives as a string, and 'promo_flag' gets renamed to 'is_promo'.
    tx = tx.rename(columns={"promo_flag": "is_promo"})
    tx["units"] = tx["units"].astype("string")
    out["transactions"] = tx
    return out


def promo_mislabel(
    feeds: dict[str, pd.DataFrame], seed: int = 7, frac: float = 0.25, **_
) -> dict[str, pd.DataFrame]:
    """Flip promo_flag on a chunk of organic-demand rows.

    The units don't change, but the label lies -- the classic feature-poisoning
    bug that quietly wrecks a promo-aware forecast. Shows up as distribution drift.
    """
    rng = np.random.default_rng(seed)
    out = {k: v.copy() for k, v in feeds.items()}
    tx = out["transactions"]
    organic = tx.index[tx["promo_flag"] == 0].to_numpy()
    if len(organic):
        flip = rng.choice(organic, size=int(len(organic) * frac), replace=False)
        tx.loc[flip, "promo_flag"] = 1
    out["transactions"] = tx
    return out


def volume_spike(
    feeds: dict[str, pd.DataFrame], seed: int = 7, factor: int = 8, **_
) -> dict[str, pd.DataFrame]:
    """Duplicate the last day's transactions `factor` times.

    Simulates a re-delivery / double-publish that balloons row counts.
    """
    out = {k: v.copy() for k, v in feeds.items()}
    tx = out["transactions"]
    last_day = tx["ts"].max().normalize()
    recent = tx[tx["ts"] >= last_day]
    dup = pd.concat([recent] * factor, ignore_index=True)
    out["transactions"] = pd.concat([tx, dup], ignore_index=True).sort_values("ts")
    out["transactions"] = out["transactions"].reset_index(drop=True)
    return out


_REGISTRY = {
    "freshness_drop": freshness_drop,
    "schema_drift": schema_drift,
    "promo_mislabel": promo_mislabel,
    "volume_spike": volume_spike,
}


def apply(name: str, feeds: dict[str, pd.DataFrame], seed: int = 7) -> dict[str, pd.DataFrame]:
    if name not in _REGISTRY:
        raise ValueError(f"unknown fault {name!r}; choose from {list(_REGISTRY)}")
    return _REGISTRY[name](feeds, seed=seed)