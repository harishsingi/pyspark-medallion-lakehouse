"""Auto Loader-style incremental file ingestion.

Databricks Auto Loader watches a landing location and processes only the
files it has not seen, tracking progress in a checkpoint so restarts and
re-runs never re-read the whole folder. This module implements the same
contract locally, with the standard library:

- A checkpoint file records ``filename -> sha256`` for every processed file.
- A run processes only new files, plus a file whose content changed under
  the same name (a re-delivery); unchanged files are skipped.
- Bronze rows are append-only and carry provenance: ``_source_file``,
  ``_ingest_batch`` and ``_ingested_at``. Re-processing a changed file is
  safe because Silver dedupes on the business key by latest ``updated_at``.

On Databricks the equivalent is ``spark.readStream.format("cloudFiles")``
with ``cloudFiles.schemaLocation`` pointing at a checkpoint — see
``spark_transforms.autoloader_ingest``.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .exceptions import IngestionError
from .logging_config import get_logger

log = get_logger(__name__)

# Which landing files belong to which logical table.
FILE_TABLE_PREFIXES = {"orders": "orders", "returns": "returns", "products": "products"}


@dataclass
class IngestResult:
    files_seen: int = 0
    files_processed: int = 0
    rows_in: int = 0
    per_table_rows: dict[str, int] = field(default_factory=dict)


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _table_for(filename: str) -> str | None:
    for table, prefix in FILE_TABLE_PREFIXES.items():
        if filename.startswith(prefix):
            return table
    return None


def _load_checkpoint(path: Path) -> dict[str, str]:
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise IngestionError(f"checkpoint is not valid JSON: {path}: {exc}") from exc
    if not isinstance(data, dict):
        raise IngestionError(f"checkpoint must be a JSON object: {path}")
    return {str(k): str(v) for k, v in data.items()}


def _save_checkpoint(path: Path, checkpoint: dict[str, str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(checkpoint, indent=2, sort_keys=True), encoding="utf-8")
    tmp.replace(path)


def ingest_landing(
    landing_dir: str | Path,
    bronze_dir: str | Path,
    checkpoint_path: str | Path,
    batch_id: str,
) -> IngestResult:
    """Process new/changed landing files into Bronze JSONL tables."""
    landing_dir = Path(landing_dir)
    bronze_dir = Path(bronze_dir)
    checkpoint_path = Path(checkpoint_path)
    if not landing_dir.exists():
        raise IngestionError(f"landing directory does not exist: {landing_dir}")
    bronze_dir.mkdir(parents=True, exist_ok=True)
    checkpoint = _load_checkpoint(checkpoint_path)
    result = IngestResult()
    ingested_at = datetime.now(timezone.utc).isoformat()

    for file_path in sorted(landing_dir.glob("*.json")):
        result.files_seen += 1
        digest = _sha256(file_path)
        if checkpoint.get(file_path.name) == digest:
            log.info("skip unchanged file %s", file_path.name)
            continue
        table = _table_for(file_path.name)
        if table is None:
            log.warning("skip unrecognised landing file %s", file_path.name)
            continue
        try:
            records = json.loads(file_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            raise IngestionError(f"landing file is not valid JSON: {file_path}: {exc}") from exc
        if not isinstance(records, list):
            raise IngestionError(f"landing file must contain a JSON array: {file_path}")
        bronze_file = bronze_dir / f"{table}.jsonl"
        with bronze_file.open("a", encoding="utf-8") as fh:
            for record in records:
                row: dict[str, Any] = dict(record) if isinstance(record, dict) else {"_raw": record}
                row["_source_file"] = file_path.name
                row["_ingest_batch"] = batch_id
                row["_ingested_at"] = ingested_at
                fh.write(json.dumps(row) + "\n")
        checkpoint[file_path.name] = digest
        result.files_processed += 1
        result.rows_in += len(records)
        result.per_table_rows[table] = result.per_table_rows.get(table, 0) + len(records)
        log.info("ingested %s table=%s rows=%d", file_path.name, table, len(records))

    _save_checkpoint(checkpoint_path, checkpoint)
    log.info(
        "ingestion done files_seen=%d files_processed=%d rows_in=%d",
        result.files_seen, result.files_processed, result.rows_in,
    )
    return result
