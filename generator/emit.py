"""Synthetic multi-store grocery data generator.

Emits the four source feeds (transactions, inventory, deliveries, shrink)
for N stores across D days, with realistic structure a forecaster can learn:

  * day-of-week seasonality (weekend lift)
  * annual seasonality (mild sinusoid)
  * per-store size multipliers
  * promotions that lift demand and set promo_flag
  * price noise around a catalog base price

Deterministic given a seed, so tests and CI are reproducible. Writes parquet
locally by default; the same frames feed the Pub/Sub publisher in ingest/.

Usage:
    python -m generator.emit --stores 100 --days 30 --out ./data
    python -m generator.emit --stores 100 --days 30 --fault schema_drift
"""
from __future__ import annotations

import argparse
import uuid
from pathlib import Path

import numpy as np
import pandas as pd

from schema import SKUS, SHRINK_REASONS


def _seasonal_multiplier(dates: pd.Series) -> np.ndarray:
    """Combine weekend lift and a gentle annual cycle into a demand factor."""
    dow = dates.dt.dayofweek.to_numpy()
    weekend = np.where(dow >= 5, 1.35, 1.0)
    doy = dates.dt.dayofyear.to_numpy()
    annual = 1.0 + 0.15 * np.sin(2 * np.pi * doy / 365.0)
    return weekend * annual


def generate(
    stores: int = 20,
    days: int = 30,
    seed: int = 7,
    start: str = "2026-01-01",
) -> dict[str, pd.DataFrame]:
    """Generate all four feeds. Returns {feed_name: DataFrame}."""
    rng = np.random.default_rng(seed)
    start_ts = pd.Timestamp(start)
    dates = pd.date_range(start_ts, periods=days, freq="D")
    store_ids = list(range(1, stores + 1))
    # Each store has a stable size factor so store 3 is consistently bigger.
    store_size = {s: rng.uniform(0.6, 1.6) for s in store_ids}

    tx_rows, inv_rows, del_rows, shr_rows = [], [], [], []

    for day in dates:
        season = _seasonal_multiplier(pd.Series([day]))[0]
        for store_id in store_ids:
            size = store_size[store_id]
            for sku, base_price, _cat in SKUS:
                # Base demand for this store/sku/day.
                lam = 8.0 * size * season * rng.uniform(0.8, 1.2)
                # ~12% of store/sku/days run a promo -> demand lift.
                on_promo = rng.random() < 0.12
                if on_promo:
                    lam *= 1.8
                units = int(rng.poisson(lam))
                if units <= 0:
                    continue

                # Spread the day's units across a few intraday transactions.
                n_tx = max(1, int(rng.integers(1, 4)))
                split = rng.multinomial(units, [1 / n_tx] * n_tx)
                for k, u in enumerate(split):
                    if u == 0:
                        continue
                    hour = int(rng.integers(7, 21))
                    ts = day + pd.Timedelta(hours=hour, minutes=int(rng.integers(0, 60)))
                    price = round(base_price * rng.uniform(0.95, 1.05), 2)
                    if on_promo:
                        price = round(price * 0.8, 2)
                    tx_rows.append(
                        {
                            "event_id": str(uuid.UUID(bytes=rng.bytes(16))),
                            "store_id": store_id,
                            "sku": sku,
                            "ts": ts,
                            "units": int(u),
                            "unit_price": price,
                            "promo_flag": 1 if on_promo else 0,
                        }
                    )

                # One end-of-day inventory snapshot per store/sku.
                on_hand = max(0, int(rng.integers(10, 60) - units))
                inv_rows.append(
                    {
                        "store_id": store_id,
                        "sku": sku,
                        "ts": day + pd.Timedelta(hours=22),
                        "on_hand": on_hand,
                    }
                )

                # Deliveries land a few times a week.
                if rng.random() < 0.4:
                    del_rows.append(
                        {
                            "store_id": store_id,
                            "sku": sku,
                            "ts": day + pd.Timedelta(hours=6),
                            "qty_received": int(rng.integers(10, 80)),
                        }
                    )

                # Shrink is rarer and skews to perishables.
                if rng.random() < 0.08:
                    shr_rows.append(
                        {
                            "store_id": store_id,
                            "sku": sku,
                            "ts": day + pd.Timedelta(hours=23),
                            "units_lost": int(rng.integers(1, 6)),
                            "reason": SHRINK_REASONS[int(rng.integers(0, len(SHRINK_REASONS)))],
                        }
                    )

    feeds = {
        "transactions": pd.DataFrame(tx_rows),
        "inventory": pd.DataFrame(inv_rows),
        "deliveries": pd.DataFrame(del_rows),
        "shrink": pd.DataFrame(shr_rows),
    }
    return _coerce(feeds)


def _coerce(feeds: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
    """Pin dtypes so downstream contract checks see exactly what they expect."""
    from schema import SCHEMAS

    for name, df in feeds.items():
        for col, dtype in SCHEMAS[name].items():
            if col in df.columns:
                df[col] = df[col].astype(dtype)
        feeds[name] = df.sort_values("ts").reset_index(drop=True)
    return feeds


def write_parquet(feeds: dict[str, pd.DataFrame], out: str | Path) -> None:
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    for name, df in feeds.items():
        df.to_parquet(out / f"{name}.parquet", index=False)


def _cli() -> None:
    p = argparse.ArgumentParser(description="Generate synthetic grocery feeds")
    p.add_argument("--stores", type=int, default=20)
    p.add_argument("--days", type=int, default=30)
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--out", default="./data")
    p.add_argument(
        "--fault",
        choices=["freshness_drop", "schema_drift", "promo_mislabel", "volume_spike"],
        default=None,
        help="Inject a data fault so you can watch the forecast gate catch it.",
    )
    args = p.parse_args()

    feeds = generate(stores=args.stores, days=args.days, seed=args.seed)
    if args.fault:
        from generator import faults

        feeds = faults.apply(args.fault, feeds, seed=args.seed)
        print(f"Injected fault: {args.fault}")

    write_parquet(feeds, args.out)
    for name, df in feeds.items():
        print(f"  {name:13s} {len(df):>8,} rows -> {args.out}/{name}.parquet")


if __name__ == "__main__":
    _cli()