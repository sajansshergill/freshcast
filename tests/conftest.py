import pandas as pd
import pytest

from generator import emit, faults


@pytest.fixture(scope="session")
def clean_feeds():
    return emit.generate(stores=10, days=30, seed=7)


@pytest.fixture
def split(clean_feeds):
    """Return (baseline, current) split on the 60th time percentile."""
    def _split(feeds, q=0.6):
        base, cur = {}, {}
        for name, df in feeds.items():
            if name.startswith("_") or "ts" not in df.columns:
                continue
            cut = df["ts"].quantile(q)
            base[name] = df[df["ts"] <= cut].reset_index(drop=True)
            cur[name] = df[df["ts"] > cut].reset_index(drop=True)
        return base, cur

    return _split


@pytest.fixture
def make_fault(clean_feeds):
    def _make(name):
        return faults.apply(name, emit.generate(stores=10, days=30, seed=7))
    return _make