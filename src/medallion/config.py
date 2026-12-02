"""Pipeline configuration: Unity Catalog naming and per-table dedupe keys.

Config is data, not code. The JSON file is validated strictly at load time:
an unknown key, a missing section, or a bad type fails fast with ConfigError
instead of surfacing halfway through a run.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

from .exceptions import ConfigError

_ALLOWED_KEYS = {"catalog", "schemas", "landing_volume", "tables", "dedupe_keys"}
_REQUIRED_SCHEMAS = {"bronze", "silver", "gold"}
_KNOWN_TABLES = {"orders", "returns", "products"}


@dataclass(frozen=True)
class PipelineConfig:
    """Validated pipeline configuration."""

    catalog: str
    schemas: dict[str, str]
    landing_volume: str
    tables: dict[str, str]
    dedupe_keys: dict[str, str]

    def qualified(self, layer: str, logical_table: str) -> str:
        """Unity Catalog three-level name: catalog.schema.table."""
        if layer not in self.schemas:
            raise ConfigError(f"unknown layer {layer!r}; expected one of {sorted(self.schemas)}")
        if logical_table not in self.tables:
            raise ConfigError(f"unknown table {logical_table!r}; expected one of {sorted(self.tables)}")
        return f"{self.catalog}.{self.schemas[layer]}.{self.tables[logical_table]}"

    def volume_path(self) -> str:
        """Unity Catalog volume path where landing files arrive."""
        return f"/Volumes/{self.catalog}.{self.schemas['bronze']}.{self.landing_volume}"


def load_config(path: str | Path) -> PipelineConfig:
    """Load and validate a pipeline config JSON file."""
    path = Path(path)
    if not path.exists():
        raise ConfigError(f"config file not found: {path}")
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ConfigError(f"config file is not valid JSON: {path}: {exc}") from exc
    if not isinstance(raw, dict):
        raise ConfigError("config root must be a JSON object")
    unknown = set(raw) - _ALLOWED_KEYS
    if unknown:
        raise ConfigError(f"unknown config keys: {sorted(unknown)}")
    missing = _ALLOWED_KEYS - set(raw)
    if missing:
        raise ConfigError(f"missing config keys: {sorted(missing)}")
    if not isinstance(raw["catalog"], str) or not raw["catalog"]:
        raise ConfigError("catalog must be a non-empty string")
    if not isinstance(raw["landing_volume"], str) or not raw["landing_volume"]:
        raise ConfigError("landing_volume must be a non-empty string")
    for section in ("schemas", "tables", "dedupe_keys"):
        if not isinstance(raw[section], dict) or not raw[section]:
            raise ConfigError(f"{section} must be a non-empty object")
        for key, value in raw[section].items():
            if not isinstance(value, str) or not value:
                raise ConfigError(f"{section}.{key} must be a non-empty string")
    if set(raw["schemas"]) != _REQUIRED_SCHEMAS:
        raise ConfigError(f"schemas must be exactly {sorted(_REQUIRED_SCHEMAS)}")
    if set(raw["tables"]) != _KNOWN_TABLES:
        raise ConfigError(f"tables must be exactly {sorted(_KNOWN_TABLES)}")
    if set(raw["dedupe_keys"]) != _KNOWN_TABLES:
        raise ConfigError(f"dedupe_keys must cover exactly {sorted(_KNOWN_TABLES)}")
    return PipelineConfig(
        catalog=raw["catalog"],
        schemas=dict(raw["schemas"]),
        landing_volume=raw["landing_volume"],
        tables=dict(raw["tables"]),
        dedupe_keys=dict(raw["dedupe_keys"]),
    )
