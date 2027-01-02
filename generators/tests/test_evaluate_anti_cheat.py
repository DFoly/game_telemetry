"""Tests for the host-side anti-cheat evaluation CLI helpers."""

from __future__ import annotations

from typing import Any

import pytest

from scripts.evaluate_anti_cheat import (
    DEFAULT_SCENARIO,
    parse_export_payload,
    truth_types_from_scenario,
)
from scripts.verification_common import VerificationError


def _raw_row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "window_start": "2026-01-05T18:00:00+00:00",
        "window_end": "2026-01-05T19:00:00+00:00",
        "player_id": "p_000001",
        "damage_events": 10,
        "accuracy": 0.2,
        "headshot_rate": 0.1,
        "mean_reaction_ms": 500.0,
        "pre_aim_ratio": 0.2,
        "reports_received": 0,
        "flag_aim": False,
        "flag_info": False,
        "flag_reported": False,
        "flagged": False,
        "flag_reasons": [],
    }
    row.update(overrides)
    return row


def test_truth_types_from_fixture_scenario() -> None:
    truth = truth_types_from_scenario(DEFAULT_SCENARIO)
    assert len(truth) == 80
    assert set(truth.values()) <= {"aim", "info", "none"}
    assert "aim" in truth.values()
    assert "info" in truth.values()
    assert "none" in truth.values()


def test_parse_export_payload_parses_rows_and_rejects_invalid() -> None:
    payload = {
        "row_count": 1,
        "rows": [_raw_row()],
    }
    rows = parse_export_payload(payload)
    assert len(rows) == 1
    assert rows[0].player_id == "p_000001"
    assert rows[0].accuracy == 0.2

    with pytest.raises(VerificationError, match="row_count"):
        parse_export_payload({"row_count": 2, "rows": [_raw_row()]})
    with pytest.raises(VerificationError, match="hidden truth"):
        parse_export_payload(
            {"row_count": 1, "rows": [_raw_row(cheater_type="aim")]}
        )
    with pytest.raises(VerificationError, match="duplicate"):
        parse_export_payload(
            {"row_count": 2, "rows": [_raw_row(), _raw_row()]}
        )
    with pytest.raises(VerificationError, match="missing field"):
        bad = _raw_row()
        bad.pop("accuracy")
        parse_export_payload({"row_count": 1, "rows": [bad]})
