"""The forecast gate.

Runs every check, rolls the results into a per-store trust store, and decides
whether each store/feed's forecast ships, ships-flagged, or is quanrantined.
This is the object the Dagster asset check and the CI gate both call.

Trust score = mean of the check scores for that slice (ok=1.0/warn=0.5/fail=0.0).
The threshold live in contracts.yml so ops can tune them without code changes.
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
    slice_scores: dict[tuple[str, int], float]   # (feed, store_id) -> score
    slice_status: dict[tuple[str, int], str]   # -> "pass" | "warn" | "quarantine"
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