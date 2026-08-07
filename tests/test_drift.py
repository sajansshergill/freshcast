import numpy as np
from quality import drift
from quality.contracts import load_contracts


def test_psi_zero_for_same_distribution():
    rng = np.random.default_rng(0)
    x = rng.normal(size=5000)
    assert drift.psi(x, x.copy()) < 0.01


def test_psi_high_for_shifted_distribution():
    rng = np.random.default_rng(0)
    a = rng.normal(0, 1, 5000)
    b = rng.normal(3, 1, 5000)
    assert drift.psi(a, b) > 0.25


def test_volume_spike_flagged(split, make_fault):
    contracts = load_contracts()
    faulted = make_fault("volume_spike")
    base, cur = split(faulted)
    res = drift.volume_check("transactions", cur["transactions"], base["transactions"], contracts)
    assert any(r.status == "fail" for r in res.values())


def test_promo_mislabel_shows_drift(split, clean_feeds, make_fault):
    # Drift is measured against a *trusted* clean baseline; the incoming batch
    # is the one carrying the mislabel.
    contracts = load_contracts()
    base, _ = split(clean_feeds)
    faulted = make_fault("promo_mislabel")
    _, cur = split(faulted)
    res = drift.drift_check("transactions", cur["transactions"], base["transactions"], contracts)
    assert res.status in ("warn", "fail")