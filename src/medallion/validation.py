"""Silver-layer record validation.

Every Bronze record is checked before it may enter Silver. A record that
fails is never dropped silently: it goes to quarantine with *every* reason
attached, so a bad feed can be diagnosed from the quarantine file alone.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any

from .schema import ENUM_FIELDS, SCHEMAS


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def validate_record(table: str, record: Any) -> list[str]:
    """Return the list of validation failures for one record (empty = clean)."""
    if table not in SCHEMAS:
        return [f"unknown table {table!r}"]
    if not isinstance(record, dict):
        return ["record is not a JSON object"]
    reasons: list[str] = []
    spec = SCHEMAS[table]
    for field, kind in spec.items():
        if field not in record or record[field] is None:
            reasons.append(f"missing field: {field}")
            continue
        value = record[field]
        if kind == "str":
            if not isinstance(value, str) or not value.strip():
                reasons.append(f"{field} must be a non-empty string")
        elif kind == "int":
            if not _is_int(value):
                reasons.append(f"{field} must be an integer")
            elif value <= 0:
                reasons.append(f"{field} must be positive")
        elif kind == "number":
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                reasons.append(f"{field} must be a number")
            elif value < 0:
                reasons.append(f"{field} must not be negative")
        elif kind == "date":
            try:
                date.fromisoformat(str(value))
            except ValueError:
                reasons.append(f"{field} is not an ISO date: {value!r}")
        elif kind == "datetime":
            try:
                datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            except ValueError:
                reasons.append(f"{field} is not an ISO datetime: {value!r}")
        elif kind in ENUM_FIELDS:
            if value not in ENUM_FIELDS[kind]:
                reasons.append(f"{field} must be one of {list(ENUM_FIELDS[kind])}, got {value!r}")
    extra = set(record) - set(spec) - {k for k in record if str(k).startswith("_")}
    if extra:
        reasons.append(f"unexpected fields: {sorted(extra)}")
    return reasons
