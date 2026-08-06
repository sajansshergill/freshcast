"""Seasonal-naive baseline.

Predicts each store/sku's demand as its average for that day-of-week over recent
history. Cheap, hard to beat on stable SKUs, and the yardstick every fancier
model has to earn its keep against.
"""
from __future__ import annotations

import pandas as pd


def fit_predict(features: pd.DataFrame, horizon_dates: pd.DatetimeIndex | None = None) -> pd.DataFrame:
    """Return a forecast per store/sku for each date in `horizon_dates`
    (defaults to the day after each series' last observation)."""
    df = features.copy()
    dow_mean = (
        df.groupby(["store_id", "sku", "dow"])["units"].mean().rename("yhat").reset_index()
    )

    if horizon_dates is None:
        last = df.groupby(["store_id", "sku"])["date"].max().reset_index()
        last["date"] = last["date"] + pd.Timedelta(days=1)
        horizon = last
    else:
        keys = df[["store_id", "sku"]].drop_duplicates()
        horizon = keys.merge(pd.DataFrame({"date": horizon_dates}), how="cross")

    horizon["dow"] = horizon["date"].dt.dayofweek
    out = horizon.merge(dow_mean, on=["store_id", "sku", "dow"], how="left")
    out["yhat"] = out["yhat"].fillna(df["units"].mean()).round(2)
    out["model"] = "seasonal_naive"
    return out[["store_id", "sku", "date", "yhat", "model"]]