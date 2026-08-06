"""Gradient-boosted demand forecaster.

Trains on the engineered features to predict next-day units per store/sku.
Prefers LightGBM; falls back to scikit-learn's HistGradientBoostingRegressor,
and finally to the seasonal-naive baseline, so the pipeline always produces a
forecast even in a stripped-down environment.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from features.build_features import FEATURE_COLUMNS
from forecast import baseline


def _backend():
    try:
        import lightgbm as lgb

        return "lightgbm", lgb
    except Exception:  # pragma: no cover
        pass
    try:
        from sklearn.ensemble import HistGradientBoostingRegressor

        return "sklearn_hgb", HistGradientBoostingRegressor
    except Exception:  # pragma: no cover
        return "baseline", None


def fit_predict(features: pd.DataFrame, valid_frac: float = 0.2) -> pd.DataFrame:
    """Train on the earlier portion of each series, predict the held-out tail.

    Returns one row per predicted store/sku/day with yhat, the true units (for
    scoring), and the model name. Falls back to baseline on tiny datasets.
    """
    name, backend = _backend()
    df = features.dropna(subset=["units"]).sort_values("date").reset_index(drop=True)

    if name == "baseline" or len(df) < 50:
        out = baseline.fit_predict(df)
        out["y_true"] = np.nan
        return out

    # Time-ordered split so we never train on the future.
    cut = int(len(df) * (1 - valid_frac))
    train, valid = df.iloc[:cut], df.iloc[cut:]
    X_tr, y_tr = train[FEATURE_COLUMNS], train["units"]
    X_va = valid[FEATURE_COLUMNS]

    if name == "lightgbm":
        model = backend.LGBMRegressor(
            n_estimators=200, learning_rate=0.05, num_leaves=31,
            subsample=0.9, colsample_bytree=0.9, random_state=0, verbose=-1,
        )
        model.fit(X_tr, y_tr)
    else:  # sklearn HGB
        model = backend(max_iter=200, learning_rate=0.05, random_state=0)
        model.fit(X_tr, y_tr)

    preds = np.clip(model.predict(X_va), 0, None)
    out = valid[["store_id", "sku", "date"]].copy()
    out["yhat"] = np.round(preds, 2)
    out["y_true"] = valid["units"].to_numpy()
    out["model"] = name
    return out.reset_index(drop=True)


def wape(y_true: np.ndarray, y_pred: np.ndarray) -> float:
    """Weighted absolute percentage error -- the forecast accuracy metric."""
    y_true, y_pred = np.asarray(y_true, float), np.asarray(y_pred, float)
    denom = np.abs(y_true).sum()
    return float(np.abs(y_true - y_pred).sum() / denom) if denom else float("nan")