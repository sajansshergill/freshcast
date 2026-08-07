from quality.verdict import run_gate
from quality.contracts import load_contracts


def test_clean_run_mostly_passes(split, clean_feeds):
    contracts = load_contracts()
    base, cur = split(clean_feeds)
    report = run_gate(cur, baseline=base, contracts=contracts)
    assert report.contracts_ok
    assert report.quarantine_share <= 0.10


def test_schema_drift_breaks_contracts(split, make_fault):
    faulted = make_fault("schema_drift")
    base, cur = split(faulted)
    report = run_gate(cur, baseline=base)
    assert report.contracts_ok is False


def test_freshness_drop_flags_more_than_clean(split, clean_feeds, make_fault):
    # A lone freshness failure warns (flags) rather than quarantines; scored
    # against the trusted clean baseline, a dark store must raise flagged share.
    base, cur_c = split(clean_feeds)
    clean = run_gate(cur_c, baseline=base)
    faulted = make_fault("freshness_drop")
    _, cur_f = split(faulted)
    dirty = run_gate(cur_f, baseline=base)
    assert dirty.flagged_share > clean.flagged_share


def test_report_passed_helper(split, clean_feeds):
    base, cur = split(clean_feeds)
    report = run_gate(cur, baseline=base)
    feed, store = next(iter(report.slice_status))
    assert isinstance(report.passed(feed, store), bool)