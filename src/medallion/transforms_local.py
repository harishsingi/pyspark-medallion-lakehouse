"""Local Bronze -> Silver -> Gold transforms (standard library only).

These implement exactly the same layer contract as the PySpark code in
``spark_transforms``:

- **Silver**: validate every Bronze record, quarantine failures with all
  reasons attached, dedupe on the business key keeping the latest
  ``updated_at``, and normalise types. Locally Silver is rewritten in full
  on each run; on Databricks the same logic is a Delta merge (upsert).
- **Gold**: a star schema — ``fact_orders`` with ``dim_customer``,
  ``dim_product`` and ``dim_date`` — plus flat analytical marts for BI.
"""

from __future__ import annotations

import json
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

from .config import PipelineConfig
from .logging_config import get_logger
from .schema import SCHEMAS
from .validation import validate_record

log = get_logger(__name__)


@dataclass
class SilverResult:
    table: str
    rows_in: int = 0
    rows_out: int = 0
    rejected: int = 0
    duplicates_removed: int = 0


@dataclass
class GoldResult:
    counts: dict[str, int] = field(default_factory=dict)


def _read_jsonl(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    rows: list[dict[str, Any]] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.strip():
            rows.append(json.loads(line))
    return rows


def _write_jsonl(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, sort_keys=True) + "\n")


def _clean(table: str, record: dict[str, Any]) -> dict[str, Any]:
    """Keep only schema fields and normalise types; add the order amount."""
    row = {field_name: record[field_name] for field_name in SCHEMAS[table]}
    if table == "orders":
        row["unit_price"] = round(float(row["unit_price"]), 2)
        row["amount"] = round(int(row["quantity"]) * row["unit_price"], 2)
    return row


def build_silver(
    config: PipelineConfig,
    bronze_dir: str | Path,
    silver_dir: str | Path,
    quarantine_dir: str | Path,
    table: str,
) -> SilverResult:
    """Validate, quarantine, dedupe and normalise one Bronze table into Silver."""
    bronze_dir, silver_dir, quarantine_dir = Path(bronze_dir), Path(silver_dir), Path(quarantine_dir)
    result = SilverResult(table=table)
    bronze_rows = _read_jsonl(bronze_dir / f"{table}.jsonl")
    result.rows_in = len(bronze_rows)

    valid: list[dict[str, Any]] = []
    quarantined: list[dict[str, Any]] = []
    for record in bronze_rows:
        reasons = validate_record(table, record)
        if reasons:
            quarantined.append(
                {"record": {k: v for k, v in record.items() if not str(k).startswith("_")},
                 "reasons": reasons, "source_file": record.get("_source_file")}
            )
        else:
            valid.append(record)
    result.rejected = len(quarantined)

    key = config.dedupe_keys[table]
    latest: dict[str, dict[str, Any]] = {}
    for record in valid:
        cleaned = _clean(table, record)
        existing = latest.get(str(cleaned[key]))
        if existing is None or str(cleaned["updated_at"]) >= str(existing["updated_at"]):
            latest[str(cleaned[key])] = cleaned
    result.duplicates_removed = len(valid) - len(latest)
    silver_rows = [latest[k] for k in sorted(latest)]
    result.rows_out = len(silver_rows)

    _write_jsonl(silver_dir / f"{table}.jsonl", silver_rows)
    _write_jsonl(quarantine_dir / f"{table}_quarantine.jsonl", quarantined)
    log.info(
        "silver table=%s rows_in=%d rows_out=%d rejected=%d duplicates_removed=%d",
        table, result.rows_in, result.rows_out, result.rejected, result.duplicates_removed,
    )
    return result


def build_gold(
    silver_dir: str | Path,
    gold_dir: str | Path,
) -> GoldResult:
    """Build the Gold star schema and analytical marts from Silver tables."""
    silver_dir, gold_dir = Path(silver_dir), Path(gold_dir)
    orders = _read_jsonl(silver_dir / "orders.jsonl")
    returns = _read_jsonl(silver_dir / "returns.jsonl")
    products = _read_jsonl(silver_dir / "products.jsonl")
    result = GoldResult()

    dim_product = [
        {"product_key": i, "product_id": p["product_id"],
         "product_name": p["product_name"], "category": p["category"]}
        for i, p in enumerate(sorted(products, key=lambda r: r["product_id"]), start=1)
    ]
    product_keys = {p["product_id"]: p["product_key"] for p in dim_product}

    by_customer: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for order in orders:
        by_customer[order["customer_id"]].append(order)
    dim_customer = []
    for i, customer_id in enumerate(sorted(by_customer), start=1):
        rows = by_customer[customer_id]
        dim_customer.append(
            {
                "customer_key": i,
                "customer_id": customer_id,
                "first_order_date": min(r["order_date"] for r in rows),
                "last_order_date": max(r["order_date"] for r in rows),
                "lifetime_orders": len(rows),
            }
        )
    customer_keys = {c["customer_id"]: c["customer_key"] for c in dim_customer}

    distinct_dates = sorted({o["order_date"] for o in orders})
    dim_date = []
    for d in distinct_dates:
        parsed = date.fromisoformat(d)
        dim_date.append(
            {
                "date_key": int(parsed.strftime("%Y%m%d")),
                "date": d,
                "year": parsed.year,
                "month": parsed.month,
                "day": parsed.day,
                "weekday": parsed.strftime("%A"),
            }
        )
    date_keys = {d["date"]: d["date_key"] for d in dim_date}

    returned_qty: dict[tuple[str, str], int] = defaultdict(int)
    for ret in returns:
        returned_qty[(ret["order_id"], ret["product_id"])] += int(ret["quantity"])

    fact_orders = [
        {
            "order_id": o["order_id"],
            "customer_key": customer_keys[o["customer_id"]],
            "product_key": product_keys[o["product_id"]],
            "date_key": date_keys[o["order_date"]],
            "quantity": o["quantity"],
            "unit_price": o["unit_price"],
            "amount": o["amount"],
            "status": o["status"],
            "returned_quantity": returned_qty.get((o["order_id"], o["product_id"]), 0),
        }
        for o in sorted(orders, key=lambda r: r["order_id"])
    ]

    daily: dict[str, dict[str, Any]] = {}
    for o in orders:
        if o["status"] == "cancelled":
            continue
        bucket = daily.setdefault(
            o["order_date"],
            {"date": o["order_date"], "date_key": date_keys[o["order_date"]],
             "order_count": 0, "units_sold": 0, "gross_amount": 0.0},
        )
        bucket["order_count"] += 1
        bucket["units_sold"] += int(o["quantity"])
        bucket["gross_amount"] = round(bucket["gross_amount"] + o["amount"], 2)
    mart_daily_sales = [daily[d] for d in sorted(daily)]

    by_reason: dict[str, dict[str, Any]] = {}
    for ret in returns:
        bucket = by_reason.setdefault(
            ret["reason"], {"reason": ret["reason"], "return_count": 0, "units_returned": 0}
        )
        bucket["return_count"] += 1
        bucket["units_returned"] += int(ret["quantity"])
    mart_returns_by_reason = [by_reason[r] for r in sorted(by_reason)]

    outputs = {
        "dim_customer": dim_customer,
        "dim_product": dim_product,
        "dim_date": dim_date,
        "fact_orders": fact_orders,
        "mart_daily_sales": mart_daily_sales,
        "mart_returns_by_reason": mart_returns_by_reason,
    }
    for name, rows in outputs.items():
        _write_jsonl(gold_dir / f"{name}.jsonl", rows)
        result.counts[name] = len(rows)
        log.info("gold table=%s rows=%d", name, len(rows))
    return result
