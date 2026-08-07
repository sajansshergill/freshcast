from quality.freshness import freshness_check
from quality.contracts import load_contracts


def test_all_fresh_when_clean(split, clean_feeds):
    contracts = load_contracts()
    _, cur = split(clean_feeds)
    res = freshness_check("transactions", cur["transactions"], contracts)
    assert all(r.status == "ok" for r in res.values())


def test_freshness_drop_flags_dark_stores(make_fault):
    contracts = load_contracts()
    faulted = make_fault("freshness_drop")
    dark = set(faulted["_dark_stores"]["store_id"])
    # Evaluate as-of the global max ts so dark stores look stale.
    as_of = faulted["transactions"]["ts"].max()
    res = freshness_check("transactions", faulted["transactions"], contracts, as_of=as_of)
    flagged = {s for s, r in res.items() if r.status == "fail"}
    assert dark & flagged, f"expected some of {dark} flagged, got {flagged}"