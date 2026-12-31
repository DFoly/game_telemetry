"""Pure row comparison and checksum helpers for batch Gold tables."""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

from spark.batch.batch_gold_model import (
    BATCH_AUDIT_COLUMNS,
    BATCH_GOLD_COLUMNS,
    BATCH_PRIMARY_KEYS,
)
from spark.gold_reconciliation import (
    FLOAT_TOLERANCE,
    RowComparison,
    normalize_value,
    wire_value,
)
from spark.utils.checksums import sorted_line_checksum

_ROW_FIELD_SEPARATOR = "\x1f"


def batch_business_columns(table: str) -> tuple[str, ...]:
    audit = set(BATCH_AUDIT_COLUMNS[table])
    return tuple(
        column
        for column in BATCH_GOLD_COLUMNS[table]
        if column not in audit
    )


def batch_row_key(
    table: str, row: Mapping[str, Any]
) -> tuple[str, ...]:
    keys: list[str] = []
    for column in BATCH_PRIMARY_KEYS[table]:
        value = normalize_value(row.get(column))
        keys.append("<null>" if value is None else str(value))
    return tuple(keys)


def batch_key_checksum(
    table: str, rows: Sequence[Mapping[str, Any]]
) -> str:
    keys = ["|".join(batch_row_key(table, row)) for row in rows]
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
    return str(value)


def batch_row_checksum(
    table: str,
    rows: Sequence[Mapping[str, Any]],
    *,
    columns: Sequence[str] | None = None,
) -> str:
    selected = (
        tuple(columns)
        if columns is not None
        else batch_business_columns(table)
    )
    texts = [
        _ROW_FIELD_SEPARATOR.join(
            _canonical_field(row[column]) for column in selected
        )
        for row in rows
    ]
    return sorted_line_checksum(texts, trailing_newline=True)


def _values_equal(
    expected: Any, actual: Any, *, tolerance: float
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


def compare_batch_rows(
    table: str,
    expected_rows: Sequence[Mapping[str, Any]],
    actual_rows: Sequence[Mapping[str, Any]],
    *,
    tolerance: float = FLOAT_TOLERANCE,
    sample_limit: int = 5,
) -> RowComparison:
    expected_by_key = {
        batch_row_key(table, row): row for row in expected_rows
    }
    actual_by_key = {
        batch_row_key(table, row): row for row in actual_rows
    }
    missing = len(set(expected_by_key) - set(actual_by_key))
    extra = len(set(actual_by_key) - set(expected_by_key))
    mismatches = 0
    samples: list[dict[str, Any]] = []
    columns = batch_business_columns(table)
    for key in sorted(set(expected_by_key) & set(actual_by_key)):
        expected = expected_by_key[key]
        actual = actual_by_key[key]
        for column in columns:
            if _values_equal(
                expected.get(column), actual.get(column), tolerance=tolerance
            ):
                continue
            mismatches += 1
            if len(samples) < sample_limit:
                samples.append(
                    {
                        "key": list(key),
                        "column": column,
                        "expected": wire_value(expected.get(column)),
                        "actual": wire_value(actual.get(column)),
                    }
                )
    return RowComparison(
        missing_keys=missing,
        extra_keys=extra,
        value_mismatches=mismatches,
        sample_mismatches=tuple(samples),
    )


def normalize_batch_row(row: Mapping[str, Any]) -> dict[str, Any]:
    return {key: wire_value(value) for key, value in row.items()}


__all__ = [
    "FLOAT_TOLERANCE",
    "batch_business_columns",
    "batch_key_checksum",
    "batch_row_checksum",
    "batch_row_key",
    "compare_batch_rows",
    "normalize_batch_row",
]
