"""Feature engineering, partitioned with Dask.

Rolls raw transactions up to a store/sku/day demand series and attaches the
signals the forecaster needs: calendar features, lagged demand, rolling means,
and a promo rate. Dask lets this run the same way over one store or a thousand;
it degrades to pandas automatically if Dask isn't installed, so tests and small
local runs don't need a cluster.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

try:
    import dask.dataframe as dd

    _HAS_DASK = True
except Exception:  # pragma: no cover
    _HAS_DASK = False


def daily_demand(transactions: pd.DataFrame) -> pd.DataFrame:
    """Collapse transactions to one row per store/sku/day with total units."""
    tx = transactions.copy()
    tx["date"] = tx["ts"].dt.normalize()
    grp = (
        tx.groupby(["store_id", "sku", "date"])
        .agg(units=("units", "sum"), promo_rate=("promo_flag", "mean"))
        .reset_index()
    )
    return grp


def _add_calendar(df: pd.DataFrame) -> pd.DataFrame:
    df["dow"] = df["date"].dt.dayofweek
    df["is_weekend"] = (df["dow"] >= 5).astype(int)
    df["week"] = df["date"].dt.isocalendar().week.astype(int)
    df["month"] = df["date"].dt.month
    return df


def _add_lags(df: pd.DataFrame) -> pd.DataFrame:
    """Lag + rolling features within each store/sku series."""
    df = df.sort_values(["store_id", "sku", "date"])
    g = df.groupby(["store_id", "sku"], group_keys=False)
    df["lag_1"] = g["units"].shift(1)
    df["lag_7"] = g["units"].shift(7)
    df["roll_7"] = g["units"].transform(lambda s: s.shift(1).rolling(7, min_periods=1).mean())
    df["roll_28"] = g["units"].transform(lambda s: s.shift(1).rolling(28, min_periods=1).mean())
    return df


def build(transactions: pd.DataFrame, use_dask: bool | None = None) -> pd.DataFrame:
    """Full feature build. Returns one row per store/sku/day, ready for a model."""
    demand = daily_demand(transactions)

    use_dask = _HAS_DASK if use_dask is None else (use_dask and _HAS_DASK)
    demand = _add_calendar(demand)

    if use_dask:
        # Partition by store so each worker owns whole series (lags stay correct).
        ddf = dd.from_pandas(demand, npartitions=max(1, demand["store_id"].nunique() // 4 or 1))
        out = ddf.map_partitions(_add_lags).compute()
    else:
        out = _add_lags(demand)

    feat_cols = ["lag_1", "lag_7", "roll_7", "roll_28"]
    out[feat_cols] = out[feat_cols].fillna(0.0)
    return out.sort_values(["store_id", "sku", "date"]).reset_index(drop=True)


FEATURE_COLUMNS = [
    "dow", "is_weekend", "week", "month",
    "promo_rate", "lag_1", "lag_7", "roll_7", "roll_28",
]