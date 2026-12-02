"""Synthetic data generator: a generic orders / returns domain.

Deterministic (seeded) and deliberately imperfect: a few records are invalid
on purpose (negative quantity, missing customer, unknown status) so the
Silver quarantine path is exercised on every run. A second orders batch
re-delivers one order with a later ``updated_at`` and a corrected status, so
the dedupe-by-latest-update behaviour is visible in Silver.

Nothing here describes a real business: customers, products, prices and
dates are all invented for this portfolio project.
"""

from __future__ import annotations

import argparse
import json
import random
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from .logging_config import get_logger
from .schema import ORDER_STATUSES, PRODUCT_CATEGORIES, RETURN_REASONS

log = get_logger(__name__)

CUSTOMERS = [f"CUST-{i:03d}" for i in range(1, 21)]
PRODUCTS: list[dict[str, Any]] = [
    {
        "product_id": f"PROD-{i:03d}",
        "product_name": name,
        "category": category,
        "updated_at": "2026-01-01T00:00:00+00:00",
    }
    for i, (name, category) in enumerate(
        [
            ("Aurora Wireless Earbuds", "audio"),
            ("Pulse Smart Watch", "wearables"),
            ("Drift Desk Lamp", "home"),
            ("Trail Running Shoes", "fitness"),
            ("Voyage Travel Backpack", "accessories"),
            ("Echo Wall Speaker", "audio"),
            ("Stride Fitness Band", "wearables"),
            ("Hearth Ceramic Kettle", "home"),
            ("Summit Yoga Mat", "fitness"),
            ("Orbit Phone Stand", "accessories"),
            ("Tempo Sleep Headband", "wearables"),
            ("Grain Cutting Board", "home"),
        ],
        start=1,
    )
]
assert {p["category"] for p in PRODUCTS} <= set(PRODUCT_CATEGORIES)


def _order(rng: random.Random, order_id: str, day: date) -> dict[str, Any]:
    product = rng.choice(PRODUCTS)
    return {
        "order_id": order_id,
        "customer_id": rng.choice(CUSTOMERS),
        "product_id": product["product_id"],
        "quantity": rng.randint(1, 4),
        "unit_price": round(rng.uniform(12.0, 240.0), 2),
        "order_date": day.isoformat(),
        "status": rng.choice(ORDER_STATUSES),
        "updated_at": f"{day.isoformat()}T08:00:00+00:00",
    }


def build_batches(seed: int = 42, orders_per_batch: int = 40) -> dict[str, list[dict[str, Any]]]:
    """Build the landing batches in memory (filename -> records)."""
    rng = random.Random(seed)
    start = date(2026, 10, 1)

    batch1 = [_order(rng, f"ORD-{i:04d}", start + timedelta(days=rng.randint(0, 20)))
              for i in range(1, orders_per_batch + 1)]
    batch2 = [_order(rng, f"ORD-{i:04d}", start + timedelta(days=rng.randint(21, 40)))
              for i in range(orders_per_batch + 1, 2 * orders_per_batch + 1)]

    # Re-delivery: ORD-0001 again, later updated_at, status moved on, price fixed.
    redelivered = dict(batch1[0])
    redelivered["status"] = "delivered"
    redelivered["unit_price"] = round(redelivered["unit_price"] + 1.0, 2)
    redelivered["updated_at"] = "2026-11-05T09:30:00+00:00"
    batch2.append(redelivered)

    # Deliberately invalid records, one per failure mode.
    bad_qty = _order(rng, "ORD-BAD1", start)
    bad_qty["quantity"] = -2
    bad_customer = _order(rng, "ORD-BAD2", start)
    bad_customer.pop("customer_id")
    bad_status = _order(rng, "ORD-BAD3", start)
    bad_status["status"] = "teleported"
    batch2.extend([bad_qty, bad_customer, bad_status])

    returns: list[dict[str, Any]] = []
    for i, order in enumerate(rng.sample(batch1, 8), start=1):
        returns.append(
            {
                "return_id": f"RET-{i:04d}",
                "order_id": order["order_id"],
                "product_id": order["product_id"],
                "quantity": 1,
                "reason": rng.choice(RETURN_REASONS),
                "return_date": (start + timedelta(days=rng.randint(25, 50))).isoformat(),
                "updated_at": "2026-11-10T10:00:00+00:00",
            }
        )
    bad_return = dict(returns[0])
    bad_return["return_id"] = "RET-BAD1"
    bad_return["quantity"] = 0
    returns.append(bad_return)

    return {
        "products.json": PRODUCTS,
        "orders_batch_001.json": batch1,
        "orders_batch_002.json": batch2,
        "returns_batch_001.json": returns,
    }


def write_landing(landing_dir: str | Path, seed: int = 42) -> dict[str, int]:
    """Write the synthetic batches into a landing directory; return file -> rows."""
    landing_dir = Path(landing_dir)
    landing_dir.mkdir(parents=True, exist_ok=True)
    counts: dict[str, int] = {}
    for filename, records in build_batches(seed=seed).items():
        (landing_dir / filename).write_text(json.dumps(records, indent=2), encoding="utf-8")
        counts[filename] = len(records)
        log.info("wrote landing file %s rows=%d", filename, len(records))
    return counts


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate synthetic landing files.")
    parser.add_argument("--landing", default="data/landing", help="landing directory to write")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    counts = write_landing(args.landing, seed=args.seed)
    log.info("generated %d files, %d records total", len(counts), sum(counts.values()))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
