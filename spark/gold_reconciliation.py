"""Pure comparison and checksum helpers for Gold reconciliation."""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from spark.streaming.gold_model import (
    GOLD_COLUMNS,
    GOLD_METRIC_COLUMNS,
    GOLD_PRIMARY_KEYS,
    GOLD_TABLES,
)
from spark.utils.checksums import sorted_line_checksum

FLOAT_TOLERANCE = 1e-6
_ROW_FIELD_SEPARATOR = "\x1f"


def normalize_value(value: Any) -> Any:
    """Normalize timestamps and lists for cross-layer comparisons."""

    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        return value.astimezone(UTC)
    if isinstance(value, list):
        return [normalize_value(item) for item in value]
    if isinstance(value, tuple):
        return tuple(normalize_value(item) for item in value)
    return value


def wire_value(value: Any) -> Any:
    """Convert a row value to a JSON-safe canonical representation."""

    value = normalize_value(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, list):
        return [wire_value(item) for item in value]
    return value


def wire_row(row: Mapping[str, Any]) -> dict[str, Any]:
    return {key: wire_value(value) for key, value in row.items()}


def canonical_key_value(value: Any) -> str:
    value = normalize_value(value)
    if value is None:
        return "<null>"
    if isinstance(value, datetime):
        return value.isoformat()
    return str(value)


def row_key(table: str, row: Mapping[str, Any]) -> tuple[str, ...]:
    return tuple(
        canonical_key_value(row[column])
        for column in GOLD_PRIMARY_KEYS[table]
    )


def gold_key_checksum(
    table: str, rows: Sequence[Mapping[str, Any]]
) -> str:
    """Order-independent checksum of canonical primary keys."""

    keys = ["|".join(row_key(table, row)) for row in rows]
    return sorted_line_checksum(keys, trailing_newline=True)


def _canonical_field(value: Any) -> str:
    value = normalize_value(value)
    if value is None:
        return "<null>"
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float):
        return repr(value)
    if isinstance(value, list):
        return "[" + ",".join(_canonical_field(item) for item in value) + "]"
    return str(value)


def gold_row_checksum(
    table: str,
    rows: Sequence[Mapping[str, Any]],
    *,
    columns: Sequence[str] | None = None,
) -> str:
    """Order-independent checksum of complete canonical rows."""

    selected = (
        tuple(columns)
        if columns is not None
        else GOLD_COLUMNS[table]
    )
    texts = [
        _ROW_FIELD_SEPARATOR.join(
            _canonical_field(row[column]) for column in selected
        )
        for row in rows
    ]
    return sorted_line_checksum(texts, trailing_newline=True)


def _values_equal(
    expected: Any,
    actual: Any,
    *,
    tolerance: float,
) -> bool:
    expected = normalize_value(expected)
    actual = normalize_value(actual)
    if isinstance(expected, float) or isinstance(actual, float):
        if expected is None or actual is None:
            return expected is actual
        try:
            return math.isclose(
                float(expected),
                float(actual),
                rel_tol=tolerance,
                abs_tol=tolerance,
            )
        except (TypeError, ValueError):
            return False
    return expected == actual


@dataclass(frozen=True, slots=True)
class RowComparison:
    """Summary of one Gold expected-vs-actual row comparison."""

    missing_keys: int
    extra_keys: int
    value_mismatches: int
    sample_mismatches: tuple[dict[str, Any], ...] = ()


def compare_table_rows(
    table: str,
    expected_rows: Sequence[Mapping[str, Any]],
    actual_rows: Sequence[Mapping[str, Any]],
    *,
    columns: Sequence[str] | None = None,
    tolerance: float = FLOAT_TOLERANCE,
    sample_limit: int = 5,
) -> RowComparison:
    """Compare rows by Gold primary key and metric columns."""

    selected = (
        tuple(columns)
        if columns is not None
        else GOLD_METRIC_COLUMNS[table]
    )
    expected_by_key: dict[tuple[str, ...], Mapping[str, Any]] = {}
    actual_by_key: dict[tuple[str, ...], Mapping[str, Any]] = {}
    for row in expected_rows:
        expected_by_key[row_key(table, row)] = row
    for row in actual_rows:
        actual_by_key[row_key(table, row)] = row

    missing_keys = len(set(expected_by_key) - set(actual_by_key))
    extra_keys = len(set(actual_by_key) - set(expected_by_key))
    value_mismatches = 0
    samples: list[dict[str, Any]] = []

    for key in sorted(set(expected_by_key) & set(actual_by_key)):
        expected = expected_by_key[key]
        actual = actual_by_key[key]
        for column in selected:
            if _values_equal(
                expected[column], actual[column], tolerance=tolerance
            ):
                continue
            value_mismatches += 1
            if len(samples) < sample_limit:
                samples.append(
                    {
                        "key": list(key),
                        "column": column,
                        "expected": wire_value(expected[column]),
                        "actual": wire_value(actual[column]),
                    }
                )

    return RowComparison(
        missing_keys=missing_keys,
        extra_keys=extra_keys,
        value_mismatches=value_mismatches,
        sample_mismatches=tuple(samples),
    )


def latest_anti_cheat_rows(
    rows: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Keep the newest window per player for Postgres serving comparison."""

    latest: dict[str, Mapping[str, Any]] = {}
    for row in rows:
        player_id = str(row["player_id"])
        window_start = normalize_value(row["window_start"])
        current = latest.get(player_id)
        if current is None:
            latest[player_id] = row
            continue
        if window_start >= normalize_value(current["window_start"]):
            latest[player_id] = row
    return [
        wire_row(latest[player_id])
        for player_id in sorted(latest)
    ]


__all__ = [
    "FLOAT_TOLERANCE",
    "RowComparison",
    "canonical_key_value",
    "compare_table_rows",
    "gold_key_checksum",
    "gold_row_checksum",
    "latest_anti_cheat_rows",
    "normalize_value",
    "row_key",
    "wire_row",
    "wire_value",
]
