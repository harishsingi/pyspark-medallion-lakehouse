"""Tests for the medallion lakehouse local runner.

Written with unittest so they run with the standard library alone
(``python3 -m unittest discover``) as well as under pytest.
"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from medallion.config import load_config
from medallion.exceptions import ConfigError, TransformError
from medallion.generate_data import build_batches, write_landing
from medallion.ingestion import ingest_landing
from medallion.pipeline import run_pipeline
from medallion.spark_transforms import bronze_to_silver_spark
from medallion.transforms_local import build_gold, build_silver
from medallion.validation import validate_record

CONFIG_PATH = Path(__file__).resolve().parents[1] / "config" / "pipeline.json"


def _read_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


class MedallionTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.workdir = Path(self._tmp.name)
        self.config = load_config(CONFIG_PATH)
        write_landing(self.workdir / "landing")

    def tearDown(self) -> None:
        self._tmp.cleanup()


class TestIngestionCheckpoint(MedallionTestCase):
    def _ingest(self, batch: str = "batch-0001"):
        return ingest_landing(
            self.workdir / "landing",
            self.workdir / "bronze",
            self.workdir / "checkpoints" / "cp.json",
            batch_id=batch,
        )

    def test_first_run_processes_all_files(self) -> None:
        result = self._ingest()
        self.assertEqual(result.files_seen, 4)
        self.assertEqual(result.files_processed, 4)
        batches = build_batches()
        self.assertEqual(result.rows_in, sum(len(v) for v in batches.values()))

    def test_second_run_is_idempotent(self) -> None:
        self._ingest()
        bronze_before = (self.workdir / "bronze" / "orders.jsonl").read_text()
        result = self._ingest(batch="batch-0002")
        self.assertEqual(result.files_processed, 0)
        self.assertEqual(result.rows_in, 0)
        self.assertEqual((self.workdir / "bronze" / "orders.jsonl").read_text(), bronze_before)

    def test_new_file_is_picked_up_incrementally(self) -> None:
        self._ingest()
        extra = [
            {
                "order_id": "ORD-9001", "customer_id": "CUST-001",
                "product_id": "PROD-001", "quantity": 1, "unit_price": 10.0,
                "order_date": "2026-11-15", "status": "placed",
                "updated_at": "2026-11-15T08:00:00+00:00",
            }
        ]
        (self.workdir / "landing" / "orders_batch_003.json").write_text(json.dumps(extra))
        result = self._ingest(batch="batch-0002")
        self.assertEqual(result.files_processed, 1)
        self.assertEqual(result.per_table_rows.get("orders"), 1)

    def test_bronze_rows_carry_provenance(self) -> None:
        self._ingest()
        rows = _read_jsonl(self.workdir / "bronze" / "orders.jsonl")
        self.assertTrue(rows)
        for row in rows:
            self.assertIn("_source_file", row)
            self.assertIn("_ingested_at", row)


class TestSilver(MedallionTestCase):
    def setUp(self) -> None:
        super().setUp()
        ingest_landing(
            self.workdir / "landing", self.workdir / "bronze",
            self.workdir / "checkpoints" / "cp.json", batch_id="batch-0001",
        )

    def _silver(self, table: str):
        return build_silver(
            self.config, self.workdir / "bronze", self.workdir / "silver",
            self.workdir / "quarantine", table,
        )

    def test_bad_orders_are_quarantined_with_reasons(self) -> None:
        result = self._silver("orders")
        self.assertEqual(result.rejected, 3)  # negative qty, missing customer, bad status
        quarantine = _read_jsonl(self.workdir / "quarantine" / "orders_quarantine.jsonl")
        self.assertEqual(len(quarantine), 3)
        for entry in quarantine:
            self.assertTrue(entry["reasons"])
        reasons_text = " ".join(r for e in quarantine for r in e["reasons"])
        self.assertIn("quantity must be positive", reasons_text)
        self.assertIn("missing field: customer_id", reasons_text)
        self.assertIn("status must be one of", reasons_text)

    def test_dedupe_keeps_latest_update(self) -> None:
        result = self._silver("orders")
        self.assertEqual(result.duplicates_removed, 1)  # ORD-0001 delivered twice
        rows = _read_jsonl(self.workdir / "silver" / "orders.jsonl")
        ord1 = [r for r in rows if r["order_id"] == "ORD-0001"]
        self.assertEqual(len(ord1), 1)
        self.assertEqual(ord1[0]["status"], "delivered")
        self.assertEqual(ord1[0]["updated_at"], "2026-11-05T09:30:00+00:00")
        self.assertEqual(result.rows_in - result.rejected - result.duplicates_removed,
                         result.rows_out)

    def test_returns_quarantine_and_amount_math(self) -> None:
        ret = self._silver("returns")
        self.assertEqual(ret.rejected, 1)  # quantity 0
        self._silver("orders")
        for row in _read_jsonl(self.workdir / "silver" / "orders.jsonl"):
            self.assertAlmostEqual(row["amount"], round(row["quantity"] * row["unit_price"], 2))


class TestGold(MedallionTestCase):
    def test_star_schema_and_marts(self) -> None:
        summary = run_pipeline(self.config, self.workdir)
        gold = self.workdir / "gold"
        fact = _read_jsonl(gold / "fact_orders.jsonl")
        dim_customer = _read_jsonl(gold / "dim_customer.jsonl")
        dim_product = _read_jsonl(gold / "dim_product.jsonl")
        dim_date = _read_jsonl(gold / "dim_date.jsonl")
        silver_orders = _read_jsonl(self.workdir / "silver" / "orders.jsonl")

        self.assertEqual(len(fact), len(silver_orders))
        self.assertEqual(len(dim_product), 12)
        customer_keys = {c["customer_key"] for c in dim_customer}
        product_keys = {p["product_key"] for p in dim_product}
        date_keys = {d["date_key"] for d in dim_date}
        for row in fact:  # referential integrity of the star schema
            self.assertIn(row["customer_key"], customer_keys)
            self.assertIn(row["product_key"], product_keys)
            self.assertIn(row["date_key"], date_keys)

        mart = _read_jsonl(gold / "mart_daily_sales.jsonl")
        fact_total = round(sum(r["amount"] for r in fact if r["status"] != "cancelled"), 2)
        mart_total = round(sum(m["gross_amount"] for m in mart), 2)
        self.assertAlmostEqual(fact_total, mart_total)
        self.assertEqual(summary.gold["fact_orders"], len(fact))

        reasons = _read_jsonl(gold / "mart_returns_by_reason.jsonl")
        silver_returns = _read_jsonl(self.workdir / "silver" / "returns.jsonl")
        self.assertEqual(sum(r["return_count"] for r in reasons), len(silver_returns))


class TestValidationAndConfig(unittest.TestCase):
    def test_validate_record_flags_each_failure_mode(self) -> None:
        base = {
            "order_id": "ORD-1", "customer_id": "CUST-001", "product_id": "PROD-001",
            "quantity": 1, "unit_price": 9.99, "order_date": "2026-10-01",
            "status": "placed", "updated_at": "2026-10-01T08:00:00+00:00",
        }
        self.assertEqual(validate_record("orders", base), [])
        self.assertTrue(validate_record("orders", {**base, "quantity": -1}))
        self.assertTrue(validate_record("orders", {**base, "order_date": "10/01/2026"}))
        self.assertTrue(validate_record("orders", "not-a-record"))

    def test_config_rejects_unknown_keys(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            bad = Path(tmp) / "bad.json"
            raw = json.loads(CONFIG_PATH.read_text())
            raw["surprise"] = True
            bad.write_text(json.dumps(raw))
            with self.assertRaises(ConfigError):
                load_config(bad)

    def test_spark_path_fails_clearly_without_spark(self) -> None:
        try:
            import pyspark  # noqa: F401
        except ImportError:
            config = load_config(CONFIG_PATH)
            with self.assertRaises(TransformError):
                bronze_to_silver_spark(None, config, "orders")  # type: ignore[arg-type]


if __name__ == "__main__":
    unittest.main()
