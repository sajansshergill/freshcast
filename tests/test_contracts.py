from quality.contracts import contract_check, load_contracts


def test_clean_data_passes_contract(clean_feeds):
    contracts = load_contracts()
    for feed, df in clean_feeds.items():
        if feed.startswith("_"):
            continue
        res = contract_check(feed, df, contracts)
        assert res.status == "ok", f"{feed}: {res.reason}"


def test_schema_drift_fails_contract(make_fault):
    contracts = load_contracts()
    faulted = make_fault("schema_drift")
    res = contract_check("transactions", faulted["transactions"], contracts)
    assert res.status == "fail"
    assert "dtype" in res.reason or "missing" in res.reason


def test_contract_thresholds_present():
    contracts = load_contracts()
    assert 0 < contracts["verdict"]["quarantine_below"] <= 1.0
    for feed in ("transactions", "inventory", "deliveries", "shrink"):
        assert feed in contracts["feeds"]