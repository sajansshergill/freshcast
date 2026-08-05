"""Canonical feed schemas and shared constants for FreshCast.

Every feed the pipeline touches is declared here once, so the generator,
the ingestion layer, and the quality gate all agree on the same shape.
This is the single source of truth the contracts.yml file mirrors.
"""
from __future__ import annotations

# The four source feeds a grocery chain emits.
FEEDS = ("transactions", "inventory", "deliveries", "shrink")

# Column -> pandas dtype, per feed. The quality gate's contract check
# validates real data against exactly this.
SCHEMAS: dict[str, dict[str, str]] = {
    "transactions": {
        "event_id": "string",
        "store_id": "int64",
        "sku": "string",
        "ts": "datetime64[ns]",
        "units": "int64",
        "unit_price": "float64",
        "promo_flag": "int64",
    },
    "inventory": {
        "store_id": "int64",
        "sku": "string",
        "ts": "datetime64[ns]",
        "on_hand": "int64",
    },
    "deliveries": {
        "store_id": "int64",
        "sku": "string",
        "ts": "datetime64[ns]",
        "qty_received": "int64",
    },
    "shrink": {
        "store_id": "int64",
        "sku": "string",
        "ts": "datetime64[ns]",
        "units_lost": "int64",
        "reason": "string",
    },
}

# A small, fixed SKU catalog. Real deployments carry thousands; the shape
# is identical, this just keeps local runs fast and deterministic.
SKUS = [
    ("BANANA_ORG", 0.29, "produce"),
    ("MILK_2PCT", 3.49, "dairy"),
    ("EGGS_DZ", 4.19, "dairy"),
    ("BREAD_WHT", 2.99, "bakery"),
    ("AVOCADO_HASS", 1.25, "produce"),
    ("CHKN_BREAST", 6.99, "meat"),
    ("SPINACH_BAG", 3.29, "produce"),
    ("YOGURT_GRK", 1.19, "dairy"),
    ("TOMATO_VINE", 2.49, "produce"),
    ("SALMON_FIL", 11.99, "seafood"),
]

SHRINK_REASONS = ("expired", "damaged", "theft")

# Freshness SLA: every store is expected to report each feed at least
# this often (hours). The gate flags any store that goes silent longer.
FRESHNESS_SLA_HOURS: dict[str, int] = {
    "transactions": 6,
    "inventory": 24,
    "deliveries": 48,
    "shrink": 24,
}