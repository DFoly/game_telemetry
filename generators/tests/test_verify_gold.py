"""Tests for Step 7 Gold verification helpers."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

from scripts import verify_gold as verify
from spark.gold_reconciliation import gold_key_checksum
from spark.streaming.gold_model import (
    ANTI_CHEAT_TABLE,
    GOLD_COLUMNS,
    LIVE_CCU_TABLE,
    LIVE_MATCHMAKING_TABLE,
    SERVER_HEALTH_TABLE,
    AntiCheatThresholds,
)

BASE_TIME = datetime(2026, 1, 5, 18, 0, tzinfo=UTC)


def _ccu_row(
    window_start: datetime = BASE_TIME,
    region: str = "smoke",
    platform: str = "pc",
    active_sessions: int = 10,
) -> dict[str, Any]:
    return {
        "window_start": window_start,
        "window_end": window_start + timedelta(minutes=1),
        "region": region,
        "platform": platform,
        "active_sessions": active_sessions,
        "active_players": 8,
        "logins": 1,
        "logouts": 1,
        "heartbeats": 2,
        "updated_at": BASE_TIME + timedelta(minutes=5),
    }


def _empty_row(table: str) -> dict[str, Any]:
    return {column: None for column in GOLD_COLUMNS[table]}


def _reconciliation_result() -> dict[str, Any]:
    ccu_rows = [_ccu_row()]
    anti_cheat_row = {
        **_empty_row(ANTI_CHEAT_TABLE),
        "window_start": BASE_TIME,
        "window_end": BASE_TIME + timedelta(hours=1),
        "player_id": "player-1",
        "region": "smoke",
        "plan": "free",
        "flag_aim": False,
        "flag_info": False,
        "flag_reported": True,
        "flagged": True,
        "flag_reasons": ["reported"],
        "accuracy": 0.0,
        "headshot_rate": 0.0,
        "pre_aim_ratio": 0.0,
        "mean_reaction_ms": None,
        "updated_at": BASE_TIME + timedelta(minutes=5),
    }
    tables: dict[str, Any] = {}
    for table in (
        LIVE_CCU_TABLE,
        LIVE_MATCHMAKING_TABLE,
        SERVER_HEALTH_TABLE,
        ANTI_CHEAT_TABLE,
    ):
        if table == ANTI_CHEAT_TABLE:
            rows = [anti_cheat_row]
        elif table == LIVE_CCU_TABLE:
            rows = list(ccu_rows)
        else:
            row = _empty_row(table)
            row.update(
                window_start=BASE_TIME,
                window_end=BASE_TIME + timedelta(minutes=1),
            )
            if table == LIVE_MATCHMAKING_TABLE:
                row.update(
                    region="smoke",
                    game_id="arena",
                    mode="casual_5v5",
                )
            else:
                row.update(server_id="server-1")
            rows = [row]
        checksum = gold_key_checksum(table, rows)
        tables[table] = {
            "schema_ok": True,
            "expected_columns_ok": True,
            "columns": list(GOLD_COLUMNS[table]),
            "forbidden_columns": [],
            "count": len(rows),
            "distinct_keys": len(rows),
            "null_keys": 0,
            "duplicate_keys": 0,
            "key_checksum": checksum,
            "row_checksum": "a" * 64,
            "updated_at_null": 0,
            "expected_count": len(rows),
            "expected_key_checksum": checksum,
            "missing_keys": 0,
            "extra_keys": 0,
            "value_mismatches": 0,
            "sample_mismatches": [],
            "values_match": True,
        }
    tables[ANTI_CHEAT_TABLE]["flagged_count"] = 1
    tables[ANTI_CHEAT_TABLE]["latest_rows"] = [
        {
            **anti_cheat_row,
            "window_start": BASE_TIME.isoformat(),
            "window_end": (
                BASE_TIME + timedelta(hours=1)
            ).isoformat(),
            "updated_at": (
                BASE_TIME + timedelta(minutes=5)
            ).isoformat(),
        }
    ]
    return {"tables": tables}


def _serving_state_once() -> dict[str, dict[str, Any]]:
    ccu = _ccu_row()
    state: dict[str, dict[str, Any]] = {}
    for table in (
        LIVE_CCU_TABLE,
        LIVE_MATCHMAKING_TABLE,
        SERVER_HEALTH_TABLE,
    ):
        if table == LIVE_CCU_TABLE:
            row = ccu
        elif table == LIVE_MATCHMAKING_TABLE:
            row = {
                **_empty_row(table),
                "window_start": BASE_TIME,
                "window_end": BASE_TIME + timedelta(minutes=1),
                "region": "smoke",
                "game_id": "arena",
                "mode": "casual_5v5",
                "updated_at": BASE_TIME,
            }
        else:
            row = {
                **_empty_row(table),
                "window_start": BASE_TIME,
                "window_end": BASE_TIME + timedelta(minutes=1),
                "server_id": "server-1",
                "updated_at": BASE_TIME,
            }
        state[table] = {
            "columns": list(GOLD_COLUMNS[table]),
            "rows": [row],
        }
    state[ANTI_CHEAT_TABLE] = {
        "columns": list(GOLD_COLUMNS[ANTI_CHEAT_TABLE]),
        "rows": [
            {
                **_empty_row(ANTI_CHEAT_TABLE),
                "window_start": BASE_TIME,
                "window_end": BASE_TIME + timedelta(hours=1),
                "player_id": "player-1",
                "region": "smoke",
                "plan": "free",
                "flag_aim": False,
                "flag_info": False,
                "flag_reported": True,
                "flagged": True,
                "flag_reasons": ["reported"],
                "accuracy": 0.0,
                "headshot_rate": 0.0,
                "pre_aim_ratio": 0.0,
                "mean_reaction_ms": None,
                "updated_at": BASE_TIME,
            }
        ],
    }
    return state


def test_compare_reconciliation_accepts_valid_result() -> None:
    result = _reconciliation_result()

    assert verify.compare_gold_reconciliation(result) == []


def test_compare_reconciliation_reports_state_and_value_errors() -> None:
    result = _reconciliation_result()
    ccu = result["tables"][LIVE_CCU_TABLE]
    ccu["count"] = 0
    ccu["duplicate_keys"] = 1
    ccu["values_match"] = False
    ccu["missing_keys"] = 2
    anti_cheat = result["tables"][ANTI_CHEAT_TABLE]
    anti_cheat["flagged_count"] = 0
    anti_cheat["forbidden_columns"] = ["cheater_type"]

    errors = verify.compare_gold_reconciliation(result)
    joined = "\n".join(errors)
    assert "gold.live_ccu_1m: table is empty" in joined
    assert "gold.live_ccu_1m: duplicate primary keys" in joined
    assert "gold.live_ccu_1m: values differ" in joined
    assert "gold.anti_cheat_flags: hidden truth columns present" in joined
    assert "gold.anti_cheat_flags: fixture produced no flagged players" in joined


def test_compare_postgres_serving_matches_delta_and_detects_drift() -> None:
    result = _reconciliation_result()
    state = _serving_state_once()

    assert verify.compare_postgres_serving(state, result) == []

    state[LIVE_CCU_TABLE]["rows"][0]["active_sessions"] = 99
    state[SERVER_HEALTH_TABLE]["rows"].append(
        dict(state[SERVER_HEALTH_TABLE]["rows"][0])
    )
    state[ANTI_CHEAT_TABLE]["rows"][0]["flagged"] = False

    errors = verify.compare_postgres_serving(state, result)
    joined = "\n".join(errors)
    assert "serving.server_health_1m: count 2 != Delta 1" in joined
    assert "serving.anti_cheat_flags: latest-per-player mismatch" in joined

    state[LIVE_MATCHMAKING_TABLE]["columns"] = ["window_start"]
    errors = verify.compare_postgres_serving(state, result)
    assert any(
        "serving.live_matchmaking_1m: columns" in error
        for error in errors
    )


def test_compare_rerun_state_and_fingerprint() -> None:
    first = _reconciliation_result()
    second = _reconciliation_result()
    assert verify.compare_rerun_state(first, second) == []
    assert verify.serving_state_fingerprint(
        _serving_state_once()
    ) == verify.serving_state_fingerprint(_serving_state_once())

    second["tables"][LIVE_CCU_TABLE]["count"] = 2
    second["tables"][LIVE_CCU_TABLE]["row_checksum"] = "b" * 64
    errors = verify.compare_rerun_state(first, second)
    assert any("rerun changed count" in error for error in errors)
    assert any("rerun changed row_checksum" in error for error in errors)

    fingerprint_a = verify.serving_state_fingerprint(
        _serving_state_once()
    )
    changed = _serving_state_once()
    changed[LIVE_CCU_TABLE]["rows"][0]["active_sessions"] = 77
    fingerprint_b = verify.serving_state_fingerprint(changed)
    assert verify.compare_serving_rerun(
        fingerprint_a, fingerprint_b
    ) == ["serving.live_ccu_1m: rerun changed rows"]


def test_serving_empty_issues_allows_absent_tables_and_flags_rows() -> None:
    state = {
        table: {"columns": [], "rows": []}
        for table in (
            LIVE_CCU_TABLE,
            LIVE_MATCHMAKING_TABLE,
            SERVER_HEALTH_TABLE,
            ANTI_CHEAT_TABLE,
        )
    }
    assert verify.serving_empty_issues(state) == []
    state[LIVE_CCU_TABLE]["rows"] = [{"window_start": BASE_TIME}]
    issues = verify.serving_empty_issues(state)
    assert issues == ["serving.live_ccu_1m has 1 rows; reset serving tables"]


def test_default_thresholds_match_verifier_expectations() -> None:
    thresholds = AntiCheatThresholds()
    assert thresholds.min_damage_events == 5
    assert thresholds.aim_accuracy == 0.45
    assert thresholds.aim_headshot_rate == 0.30
    assert thresholds.reaction_time_ms == 350.0
    assert thresholds.info_pre_aim_ratio == 0.35
    assert thresholds.min_reports == 2
    assert verify.ANTI_CHEAT_TABLE == ANTI_CHEAT_TABLE
