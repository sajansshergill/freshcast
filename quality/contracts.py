"""Contract loading + the shared vocabulary the gate speaks.

A CheckResult is one check's verdict on one slice: ok / warn / fail, a numeric
score, and a human reason. Everything in the gate reduces to these.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd
import yaml

_CONTRACTS_PATH = Path(__file__).with_name("contracts.yml")

SCORE = {"ok": 1.0, "warn": 0.5, "fail": 0.0}


@dataclass
class CheckResult:
    check: str          # e.g. "contract", "freshness", "volume", "drift"
    status: str         # "ok" | "warn" | "fail"
    reason: str = ""
    detail: dict = field(default_factory=dict)

    @property
    def score(self) -> float:
        return SCORE[self.status]


def load_contracts(path: str | Path | None = None) -> dict:
    with open(path or _CONTRACTS_PATH) as f:
        return yaml.safe_load(f)


def contract_check(feed: str, df: pd.DataFrame, contracts: dict) -> CheckResult:
    """Validate a feed's schema against its contract: columns, dtypes, nulls."""
    spec = contracts["feeds"][feed]
    required = spec["required_columns"]

    missing = [c for c in required if c not in df.columns]
    if missing:
        return CheckResult(
            "contract", "fail",
            f"missing columns: {missing}",
            {"missing": missing, "got": list(df.columns)},
        )

    dtype_errs = {}
    for col, want in required.items():
        got = str(df[col].dtype)
        if got != want:
            dtype_errs[col] = {"want": want, "got": got}
    if dtype_errs:
        return CheckResult(
            "contract", "fail",
            f"dtype mismatch on {list(dtype_errs)}",
            {"dtype_errors": dtype_errs},
        )

    null_cols = [c for c in spec.get("non_null", []) if df[c].isna().any()]
    if null_cols:
        return CheckResult(
            "contract", "fail",
            f"nulls in non-nullable columns: {null_cols}",
            {"null_columns": null_cols},
        )

    return CheckResult("contract", "ok", "schema conforms")