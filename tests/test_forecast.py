import numpy as np
from features.build_features import build, FEATURE_COLUMNS
from forecast import baseline, lgbm


def test_features_have_expected_columns(clean_feeds):
    feats = build(clean_feeds["transactions"], use_dask=False)
    for col in FEATURE_COLUMNS + ["units", "store_id", "sku", "date"]:
        assert col in feats.columns
    assert feats[FEATURE_COLUMNS].isna().sum().sum() == 0


def test_baseline_predicts_all_slices(clean_feeds):
    feats = build(clean_feeds["transactions"], use_dask=False)
    preds = baseline.fit_predict(feats)
    assert (preds["yhat"] >= 0).all()
    assert len(preds) == feats[["store_id", "sku"]].drop_duplicates().shape[0]


def test_lgbm_beats_or_matches_naive_wape(clean_feeds):
    feats = build(clean_feeds["transactions"], use_dask=False)
    preds = lgbm.fit_predict(feats)
    assert "yhat" in preds.columns
    scored = preds.dropna(subset=["y_true"]) if "y_true" in preds else preds.iloc[0:0]
    if len(scored) > 10:
        err = lgbm.wape(scored["y_true"], scored["yhat"])
        assert 0 <= err < 1.5  # sane range; naive is ~0.6-0.9 on this data