"""The forecast gate.

Runs every check, rolls the results into a per-store trust score, and decides
whether each store/feed's forecast ships, ships-flagged, or is quarantined.
This is the object the Dagster asset check and the CI gate both call.

Trust score = mean of the check scores for that slice (ok=1.0/warn=0.5/fail=0.0).
The thresholds live in contracts.yml so ops can tune them without code changes.
"""
from __future__ import annotations

from dataclasses import dataclass, field

import pandas as pd

from quality import drift as drift_mod
from quality import freshness as freshness_mod
from quality.contracts import CheckResult, contract_check, load_contracts


@dataclass
class GateReport:
    contracts_ok: bool
    slice_scores: dict[tuple[str, int], float]  # (feed, store_id) -> score
    slice_status: dict[tuple[str, int], str]  # -> "pass" | "warn" | "quarantine"
    checks: list[CheckResult] = field(default_factory=list)
    quarantined: list[tuple[str, int]] = field(default_factory=list)
    warned: list[tuple[str, int]] = field(default_factory=list)

    @property
    def quarantine_share(self) -> float:
        if not self.slice_status:
            return 0.0
        return len(self.quarantined) / len(self.slice_status)

    @property
    def flagged_share(self) -> float:
        """Warned + quarantined as a share of all slices -- anything the gate
        wouldn't ship clean."""
        if not self.slice_status:
            return 0.0
        return (len(self.warned) + len(self.quarantined)) / len(self.slice_status)

    def passed(self, feed: str, store_id: int) -> bool:
        return self.slice_status.get((feed, int(store_id))) != "quarantine"

    def summary(self) -> str:
        n = len(self.slice_status)
        q = len(self.quarantined)
        return (
            f"contracts={'OK' if self.contracts_ok else 'FAIL'} | "
            f"slices={n} | quarantined={q}"
        )


def _stores(df: pd.DataFrame) -> list[int]:
    if "store_id" not in df.columns or df.empty:
        return []
    return sorted(int(store_id) for store_id in df["store_id"].dropna().unique())


def _status(score: float, contracts: dict) -> str:
    verdict = contracts["verdict"]
    if score < verdict["quarantine_below"]:
        return "quarantine"
    if score < verdict["warn_below"]:
        return "warn"
    return "pass"


def run_gate(
    feeds: dict[str, pd.DataFrame],
    baseline: dict[str, pd.DataFrame] | None = None,
    contracts: dict | None = None,
) -> GateReport:
    """Run contract, freshness, volume, and drift checks and score each slice.

    A slice is a `(feed, store_id)` pair. Feed-level checks such as contract and
    PSI drift are applied to every store in the feed; per-store checks contribute
    only to their store's score.
    """
    contracts = contracts or load_contracts()
    baseline = baseline or {}
    checks: list[CheckResult] = []
    slice_results: dict[tuple[str, int], list[CheckResult]] = {}
    contracts_ok = True

    for feed, current in feeds.items():
        if feed not in contracts["feeds"] or current is None:
            continue

        stores = _stores(current)
        contract = contract_check(feed, current, contracts)
        checks.append(contract)
        if contract.status == "fail":
            contracts_ok = False

        for store_id in stores:
            slice_results.setdefault((feed, store_id), []).append(contract)

        # If the schema is broken, skip value checks that may depend on missing
        # or mistyped columns. The contract failure is enough to quarantine.
        if contract.status == "fail" or not stores:
            continue

        spec = contracts["feeds"][feed]
        base = baseline.get(feed)

        if spec.get("gate_freshness", False):
            freshness = freshness_mod.freshness_check(feed, current, contracts)
            checks.extend(freshness.values())
            for store_id, result in freshness.items():
                slice_results.setdefault((feed, store_id), []).append(result)

        if spec.get("gate_volume", False) and base is not None and not base.empty:
            volume = drift_mod.volume_check(feed, current, base, contracts)
            checks.extend(volume.values())
            for store_id, result in volume.items():
                slice_results.setdefault((feed, store_id), []).append(result)

        if base is not None and not base.empty:
            drift = drift_mod.drift_check(feed, current, base, contracts)
            checks.append(drift)
            for store_id in stores:
                slice_results.setdefault((feed, store_id), []).append(drift)

    slice_scores = {
        key: sum(result.score for result in results) / len(results)
        for key, results in slice_results.items()
        if results
    }
    slice_status = {key: _status(score, contracts) for key, score in slice_scores.items()}
    quarantined = [key for key, status in slice_status.items() if status == "quarantine"]
    warned = [key for key, status in slice_status.items() if status == "warn"]

    return GateReport(
        contracts_ok=contracts_ok,
        slice_scores=slice_scores,
        slice_status=slice_status,
        checks=checks,
        quarantined=quarantined,
        warned=warned,
    )