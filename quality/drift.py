"""Volume and distribution drift.

Two ways a feed lies without breaking its schema:

  * volume drift  -- today's row count per store jumps or collapses vs history
                     (a double-publish, or a store half-reporting).
  * distribution drift -- the *values* shift in a way that looks like a labeling
                     error, e.g. promo_flag flipped on organic sales. Measured
                     with Population Stability Index (PSI); an optional
                     IsolationForest gives a second opinion on multivariate drift.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from quality.contracts import CheckResult


def volume_check(
    feed: str,
    current: pd.DataFrame,
    baseline: pd.DataFrame,
    contracts: dict,
) -> dict[int, CheckResult]:
    """Compare per-store DAILY row counts in `current` to per-store daily medians
    in `baseline`. Two ways to fail: a sustained shift (current median daily out
    of band) or a single-day balloon (peak day far above baseline -> a
    double-publish). Both measured like-for-like, day vs day."""
    spec = contracts["feeds"][feed]["volume"]
    lo, hi = spec["min_ratio"], spec["max_ratio"]

    def _daily(df):
        d = df.copy()
        d["_day"] = d["ts"].dt.normalize()
        return d.groupby(["store_id", "_day"]).size()

    base_daily = _daily(baseline).groupby("store_id").median()
    cur_daily = _daily(current)

    results: dict[int, CheckResult] = {}
    for store_id in cur_daily.index.get_level_values(0).unique():
        med = base_daily.get(store_id, np.nan)
        series = cur_daily.loc[store_id]
        cur_med = float(np.median(series))
        cur_peak = float(np.max(series))
        if np.isnan(med) or med == 0:
            results[int(store_id)] = CheckResult("volume", "warn", "no baseline for store")
            continue
        steady = cur_med / med
        peak = cur_peak / med
        if steady < lo or steady > hi:
            results[int(store_id)] = CheckResult(
                "volume", "fail",
                f"store {store_id} steady volume ratio {steady:.2f} outside [{lo}, {hi}]",
                {"steady_ratio": round(steady, 3), "baseline_median": float(med)},
            )
        elif peak > hi:
            results[int(store_id)] = CheckResult(
                "volume", "fail",
                f"store {store_id} single-day spike ratio {peak:.2f} > {hi}",
                {"peak_ratio": round(peak, 3), "baseline_median": float(med)},
            )
        else:
            results[int(store_id)] = CheckResult("volume", "ok", f"steady {steady:.2f} peak {peak:.2f}")
    return results


def psi(expected: np.ndarray, actual: np.ndarray, bins: int = 10) -> float:
    """Population Stability Index between two 1-D samples. Higher = more drift."""
    expected = np.asarray(expected, dtype=float)
    actual = np.asarray(actual, dtype=float)
    if len(expected) == 0 or len(actual) == 0:
        return 0.0

    eps = 1e-6
    uniq = np.unique(np.concatenate([expected, actual]))

    if len(uniq) <= bins:
        # Discrete / low-cardinality column (e.g. a binary flag): compare the
        # frequency of each category, since quantile bins would collapse.
        e_hist = np.array([(expected == u).mean() for u in uniq])
        a_hist = np.array([(actual == u).mean() for u in uniq])
    else:
        # Continuous column: quantile edges from the expected distribution.
        edges = np.unique(np.quantile(expected, np.linspace(0, 1, bins + 1)))
        if len(edges) < 3:  # near-constant column; treat as no drift
            return 0.0
        edges[0], edges[-1] = -np.inf, np.inf
        e_hist = np.histogram(expected, bins=edges)[0] / len(expected)
        a_hist = np.histogram(actual, bins=edges)[0] / len(actual)

    e_hist = np.clip(e_hist, eps, None)
    a_hist = np.clip(a_hist, eps, None)
    return float(np.sum((a_hist - e_hist) * np.log(a_hist / e_hist)))


def drift_check(
    feed: str,
    current: pd.DataFrame,
    baseline: pd.DataFrame,
    contracts: dict,
) -> CheckResult:
    """Feed-level distribution drift across the contract's drift_features."""
    spec = contracts["feeds"][feed]
    features = spec.get("drift_features", [])
    warn_t, fail_t = spec["psi_warn"], spec["psi_fail"]

    scores = {}
    for col in features:
        if col in current.columns and col in baseline.columns:
            scores[col] = round(psi(baseline[col].to_numpy(), current[col].to_numpy()), 4)

    if not scores:
        return CheckResult("drift", "ok", "no drift features")

    worst_col = max(scores, key=scores.get)
    worst = scores[worst_col]
    if worst >= fail_t:
        status = "fail"
    elif worst >= warn_t:
        status = "warn"
    else:
        status = "ok"
    return CheckResult(
        "drift", status,
        f"max PSI {worst:.3f} on '{worst_col}'",
        {"psi": scores, "warn_threshold": warn_t, "fail_threshold": fail_t},
    )


def isolation_forest_flag(
    current: pd.DataFrame, features: list[str], contamination: float = 0.05
) -> CheckResult:
    """Optional multivariate outlier rate via IsolationForest.

    A second opinion on drift for when PSI's per-column view misses joint shifts.
    Degrades to 'ok' if scikit-learn isn't installed.
    """
    try:
        from sklearn.ensemble import IsolationForest
    except Exception:  # pragma: no cover
        return CheckResult("iforest", "ok", "sklearn unavailable; skipped")

    cols = [c for c in features if c in current.columns]
    if not cols or len(current) < 50:
        return CheckResult("iforest", "ok", "insufficient data")

    X = current[cols].to_numpy(dtype=float)
    model = IsolationForest(contamination=contamination, random_state=0)
    pred = model.fit_predict(X)
    outlier_rate = float((pred == -1).mean())
    status = "warn" if outlier_rate > contamination * 2 else "ok"
    return CheckResult(
        "iforest", status,
        f"outlier rate {outlier_rate:.3f}",
        {"outlier_rate": round(outlier_rate, 4)},
    )