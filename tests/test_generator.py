import pandas as pd
from generator import emit
from schema import FEEDS, SCHEMAS


def test_generates_all_feeds(clean_feeds):
    for feed in FEEDS:
        assert feed in clean_feeds
        assert len(clean_feeds[feed]) > 0


def test_schema_matches_contract_dtypes(clean_feeds):
    for feed in FEEDS:
        df = clean_feeds[feed]
        for col, dtype in SCHEMAS[feed].items():
            assert col in df.columns, f"{feed}.{col} missing"
            assert str(df[col].dtype) == dtype, f"{feed}.{col} is {df[col].dtype}, want {dtype}"


def test_deterministic():
    a = emit.generate(stores=5, days=10, seed=1)
    b = emit.generate(stores=5, days=10, seed=1)
    pd.testing.assert_frame_equal(a["transactions"], b["transactions"])


def test_weekend_lift(clean_feeds):
    tx = clean_feeds["transactions"].copy()
    tx["dow"] = tx["ts"].dt.dayofweek
    tx["date"] = tx["ts"].dt.normalize()
    daily = tx.groupby(["date", "dow"])["units"].sum().reset_index()
    weekday = daily[daily["dow"] < 5]["units"].mean()
    weekend = daily[daily["dow"] >= 5]["units"].mean()
    assert weekend > weekday