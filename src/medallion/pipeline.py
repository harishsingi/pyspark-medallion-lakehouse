"""Pipeline orchestration: landing -> Bronze -> Silver -> Gold, locally.

The local layout mirrors the Unity Catalog layout one-for-one, so the
mapping to Databricks is mechanical:

    data/landing/            ->  /Volumes/<catalog>.bronze.<landing_volume>/
    data/bronze/<table>      ->  <catalog>.bronze.<table>
    data/silver/<table>      ->  <catalog>.silver.<table>
    data/gold/<table>        ->  <catalog>.gold.<table>
    data/quarantine/         ->  rejected records with reasons, per table
    data/checkpoints/        ->  Auto Loader-style ingestion checkpoint
"""

from __future__ import annotations

import itertools
from dataclasses import dataclass, field
from pathlib import Path

from .config import PipelineConfig
from .ingestion import ingest_landing
from .logging_config import get_logger
from .transforms_local import GoldResult, SilverResult, build_gold, build_silver

log = get_logger(__name__)

_batch_counter = itertools.count(1)


@dataclass
class PipelineSummary:
    files_seen: int = 0
    files_processed: int = 0
    rows_ingested: int = 0
    silver: dict[str, dict[str, int]] = field(default_factory=dict)
    gold: dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict:
        return {
            "files_seen": self.files_seen,
            "files_processed": self.files_processed,
            "rows_ingested": self.rows_ingested,
            "silver": self.silver,
            "gold": self.gold,
        }


def run_pipeline(config: PipelineConfig, workdir: str | Path) -> PipelineSummary:
    """Run one full local pipeline pass and return every layer's counts."""
    workdir = Path(workdir)
    landing = workdir / "landing"
    bronze = workdir / "bronze"
    silver = workdir / "silver"
    gold = workdir / "gold"
    quarantine = workdir / "quarantine"
    checkpoint = workdir / "checkpoints" / "ingestion_checkpoint.json"
    for directory in (bronze, silver, gold, quarantine):
        directory.mkdir(parents=True, exist_ok=True)

    batch_id = f"batch-{next(_batch_counter):04d}"
    ingest = ingest_landing(landing, bronze, checkpoint, batch_id=batch_id)

    summary = PipelineSummary(
        files_seen=ingest.files_seen,
        files_processed=ingest.files_processed,
        rows_ingested=ingest.rows_in,
    )
    for table in ("products", "orders", "returns"):
        result: SilverResult = build_silver(config, bronze, silver, quarantine, table)
        summary.silver[table] = {
            "rows_in": result.rows_in,
            "rows_out": result.rows_out,
            "rejected": result.rejected,
            "duplicates_removed": result.duplicates_removed,
        }
    gold_result: GoldResult = build_gold(silver, gold)
    summary.gold = dict(gold_result.counts)
    log.info("pipeline summary: %s", summary.to_dict())
    return summary
