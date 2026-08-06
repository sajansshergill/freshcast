"""CI gate entrypoint.

Two guarantees, enforced on every build:

  1. A clean run must NOT over-quarantine (few false positives).
  2. Each injected fault MUST be caught -- either a contract break, or the
     quarantine share rising clearly above the clean baseline.

Exits non-zero if either fails, so a regression that would let bad data reach a
forecast turns the build red.
"""
from __future__ import annotations

import sys

from generator import emit, faults
from quality.contracts import load_contracts
from quality.verdict import run_gate


def _split_baseline(feeds, q=0.6):
    """Front `q` of history = baseline; remainder = the run under test."""
    import pandas as pd  # noqa

    base, cur = {}, {}
    for name, df in feeds.items():
        if name.startswith("_") or "ts" not in df.columns:
            continue
        cut = df["ts"].quantile(q)
        base[name] = df[df["ts"] <= cut]
        cur[name] = df[df["ts"] > cut]
    return base, cur


def main() -> int:
    contracts = load_contracts()
    clean = emit.generate(stores=20, days=30, seed=7)
    base, cur = _split_baseline(clean)

    clean_report = run_gate(cur, baseline=base, contracts=contracts)
    max_clean = contracts["verdict"]["max_quarantine_share_clean"]
    print(f"[clean]   {clean_report.summary()}")

    ok = True
    if not clean_report.contracts_ok:
        print("  FAIL: clean data broke a contract")
        ok = False
    if clean_report.quarantine_share > max_clean:
        print(f"  FAIL: clean quarantine share {clean_report.quarantine_share:.1%} "
              f"> {max_clean:.1%}")
        ok = False

    for fault in ("freshness_drop", "schema_drift", "promo_mislabel", "volume_spike"):
        faulted = faults.apply(fault, emit.generate(stores=20, days=30, seed=7))
        _, fc = _split_baseline(faulted)
        # Score the poisoned current batch against the trusted clean baseline.
        rep = run_gate(fc, baseline=base, contracts=contracts)
        caught = (
            (not rep.contracts_ok)
            or (rep.quarantine_share > clean_report.quarantine_share + 0.02)
            or (rep.flagged_share > clean_report.flagged_share + 0.05)
        )
        flag = "caught" if caught else "MISSED"
        print(f"[{fault:14s}] {rep.summary()} -> {flag}")
        if not caught:
            print(f"  FAIL: fault '{fault}' slipped through the gate")
            ok = False

    print("\nGATE PASSED" if ok else "\nGATE FAILED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())