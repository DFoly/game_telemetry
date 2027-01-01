"""Tests for Gold contracts, metric rules, serving SQL and reconciliation."""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    TimestampType,
)

from spark.gold_metrics import evaluate_anti_cheat_rules
from spark.gold_reconciliation import (
    compare_table_rows,
    gold_key_checksum,
    gold_row_checksum,
    latest_anti_cheat_rows,
    wire_row,
)
from spark.streaming.gold import _TARGET_SPECS, _parse_args
from spark.streaming.gold_model import (
    ANTI_CHEAT_LATEST_CONDITION,
    ANTI_CHEAT_TABLE,
    GOLD_COLUMNS,
    GOLD_DDL,
    GOLD_PRIMARY_KEYS,
    GOLD_SCHEMAS,
    GOLD_TABLES,
    LIVE_CCU_TABLE,
    LIVE_MATCHMAKING_TABLE,
    LIVE_REVENUE_TABLE,
    SERVING_CONFLICT_CONDITIONS,
    SERVING_PRIMARY_KEYS,
    SERVER_HEALTH_TABLE,
    AntiCheatThresholds,
    gold_paths,
)
from spark.utils.postgres import (
    normalize_row_value,
    upsert_sql,
)

ROOT = Path(__file__).resolve().parents[2]
SERVING_DDL_PATH = ROOT / "scripts" / "postgres_serving_schema.sql"
BASE_TIME = datetime(2026, 1, 5, 18, 0, tzinfo=UTC)


def _sample_row(table: str, **overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {}
    for schema_field in GOLD_SCHEMAS[table].fields:
        data_type = schema_field.dataType
        if isinstance(data_type, TimestampType):
            row[schema_field.name] = BASE_TIME
        elif isinstance(data_type, BooleanType):
            row[schema_field.name] = False
        elif isinstance(data_type, DoubleType):
            row[schema_field.name] = 0.0
        elif isinstance(data_type, (IntegerType, LongType)):
            row[schema_field.name] = 0
        elif isinstance(data_type, ArrayType):
            row[schema_field.name] = []
        elif isinstance(data_type, StringType):
            row[schema_field.name] = "x"
        else:
            raise AssertionError(f"unhandled type {data_type}")
    row.update(overrides)
    return row


def _sql_table_columns(sql: str, table: str) -> tuple[str, ...]:
    match = re.search(
        rf"CREATE TABLE IF NOT EXISTS serving\.{table} \((.*?)\);",
        sql,
        re.DOTALL,
    )
    assert match is not None, f"missing DDL for serving.{table}"
    columns: list[str] = []
    for raw_line in match.group(1).splitlines():
        line = raw_line.strip().rstrip(",")
        if not line or line.upper().startswith(
            ("PRIMARY KEY", "CHECK", "UNIQUE", "FOREIGN KEY", "CONSTRAINT")
        ):
            continue
        columns.append(line.split()[0])
    return tuple(columns)


def test_gold_paths_schemas_and_primary_keys_are_consistent() -> None:
    assert GOLD_TABLES == (
        LIVE_CCU_TABLE,
        LIVE_MATCHMAKING_TABLE,
        SERVER_HEALTH_TABLE,
        ANTI_CHEAT_TABLE,
        LIVE_REVENUE_TABLE,
    )
    paths = [gold_paths(table) for table in GOLD_TABLES]
    locations = [location for path in paths for location in (path.gold, path.checkpoint)]
    assert len(locations) == len(set(locations))
    for table, path in zip(GOLD_TABLES, paths, strict=True):
        assert path.gold == f"s3a://gold/{table}"
        assert path.checkpoint == f"s3a://checkpoints/gold/{table}"
        assert GOLD_COLUMNS[table][-1] == "updated_at"
        assert set(GOLD_PRIMARY_KEYS[table]) <= set(GOLD_COLUMNS[table])
        assert GOLD_PRIMARY_KEYS[table][0] == "window_start"
        assert f"`updated_at` TIMESTAMP" in GOLD_DDL[table]

    assert GOLD_PRIMARY_KEYS[ANTI_CHEAT_TABLE] == (
        "window_start",
        "player_id",
    )
    assert SERVING_PRIMARY_KEYS[ANTI_CHEAT_TABLE] == ("player_id",)
    assert SERVING_CONFLICT_CONDITIONS[ANTI_CHEAT_TABLE] == (
        ANTI_CHEAT_LATEST_CONDITION
    )
    assert "`flag_reasons` ARRAY<STRING>" in GOLD_DDL[ANTI_CHEAT_TABLE]
    with pytest.raises(ValueError, match="unknown Gold table"):
        gold_paths("missing")


def test_gold_schemas_exclude_hidden_truth_fields() -> None:
    forbidden = {
        "true_skill",
        "activity_tier",
        "lifetime_days",
        "cheater_type",
        "cheat_intensity",
    }
    all_columns = {
        column for columns in GOLD_COLUMNS.values() for column in columns
    }
    assert not all_columns & forbidden
    p50 = GOLD_SCHEMAS[LIVE_MATCHMAKING_TABLE]["queue_time_p50_ms"]
    assert isinstance(p50.dataType, DoubleType)
    assert p50.nullable
    assert GOLD_SCHEMAS[LIVE_MATCHMAKING_TABLE]["max_team_size"].nullable
    assert GOLD_SCHEMAS[ANTI_CHEAT_TABLE]["mean_reaction_ms"].nullable
    assert GOLD_SCHEMAS[ANTI_CHEAT_TABLE]["plan"].nullable
    assert isinstance(
        GOLD_SCHEMAS[LIVE_CCU_TABLE]["active_sessions"].dataType, LongType
    )
    assert isinstance(
        GOLD_SCHEMAS[SERVER_HEALTH_TABLE]["capacity"].dataType, IntegerType
    )
    assert isinstance(
        GOLD_SCHEMAS[ANTI_CHEAT_TABLE]["flag_reasons"].dataType, ArrayType
    )
    assert GOLD_COLUMNS[LIVE_REVENUE_TABLE] == (
        "window_start",
        "window_end",
        "region",
        "platform",
        "currency",
        "purchase_count",
        "refund_count",
        "gross_revenue_cents",
        "refund_amount_cents",
        "net_revenue_cents",
        "updated_at",
    )
    assert GOLD_PRIMARY_KEYS[LIVE_REVENUE_TABLE] == (
        "window_start",
        "region",
        "platform",
        "currency",
    )
    assert SERVING_PRIMARY_KEYS[LIVE_REVENUE_TABLE] == (
        "window_start",
        "region",
        "platform",
        "currency",
    )
    for column in (
        "purchase_count",
        "refund_count",
        "gross_revenue_cents",
        "refund_amount_cents",
        "net_revenue_cents",
    ):
        assert isinstance(
            GOLD_SCHEMAS[LIVE_REVENUE_TABLE][column].dataType, LongType
        )
    assert _TARGET_SPECS[LIVE_REVENUE_TABLE].topics == ("purchases",)
    assert _TARGET_SPECS[LIVE_REVENUE_TABLE].enricher is None


def test_serving_ddl_matches_gold_schemas_and_keys() -> None:
    sql = SERVING_DDL_PATH.read_text(encoding="utf-8")
    assert "CREATE SCHEMA IF NOT EXISTS serving;" in sql
    for table in GOLD_TABLES:
        assert _sql_table_columns(sql, table) == GOLD_COLUMNS[table]
    for key in SERVING_PRIMARY_KEYS[LIVE_CCU_TABLE]:
        assert key in _sql_table_columns(sql, LIVE_CCU_TABLE)
    assert "player_id TEXT NOT NULL PRIMARY KEY" in sql
    assert (
        "PRIMARY KEY (window_start, region, game_id, mode)" in sql
    )
    assert (
        "PRIMARY KEY (window_start, region, platform, currency)" in sql
    )


def test_anti_cheat_rules_thresholds_and_reason_order() -> None:
    defaults = AntiCheatThresholds()

    flags = evaluate_anti_cheat_rules(
        damage_events=7,
        accuracy=0.99,
        headshot_rate=0.99,
        mean_reaction_ms=100.0,
        pre_aim_ratio=0.99,
        reports_received=0,
        thresholds=defaults,
    )
    assert flags == (False, False, False, False, [])

    accuracy = evaluate_anti_cheat_rules(
        damage_events=8,
        accuracy=0.45,
        headshot_rate=0.44,
        mean_reaction_ms=351.0,
        pre_aim_ratio=0.39,
        reports_received=0,
        thresholds=defaults,
    )
    assert accuracy == (True, False, False, True, ["aim:accuracy"])

    headshot = evaluate_anti_cheat_rules(
        damage_events=8,
        accuracy=0.44,
        headshot_rate=0.45,
        mean_reaction_ms=351.0,
        pre_aim_ratio=0.39,
        reports_received=0,
        thresholds=defaults,
    )
    assert headshot == (True, False, False, True, ["aim:headshot"])

    reaction = evaluate_anti_cheat_rules(
        damage_events=8,
        accuracy=0.44,
        headshot_rate=0.44,
        mean_reaction_ms=350.0,
        pre_aim_ratio=0.39,
        reports_received=0,
        thresholds=defaults,
    )
    assert reaction == (
        True,
        True,
        False,
        True,
        ["aim:reaction", "info:reaction"],
    )

    pre_aim = evaluate_anti_cheat_rules(
        damage_events=8,
        accuracy=0.44,
        headshot_rate=0.44,
        mean_reaction_ms=351.0,
        pre_aim_ratio=0.40,
        reports_received=0,
        thresholds=defaults,
    )
    assert pre_aim == (False, True, False, True, ["info:pre_aim"])

    below_reports = evaluate_anti_cheat_rules(
        damage_events=0,
        accuracy=0.0,
        headshot_rate=0.0,
        mean_reaction_ms=None,
        pre_aim_ratio=0.0,
        reports_received=2,
        thresholds=defaults,
    )
    assert below_reports == (False, False, False, False, [])

    reported = evaluate_anti_cheat_rules(
        damage_events=0,
        accuracy=0.0,
        headshot_rate=0.0,
        mean_reaction_ms=None,
        pre_aim_ratio=0.0,
        reports_received=3,
        thresholds=defaults,
    )
    assert reported == (False, False, True, True, ["reported"])

    everything = evaluate_anti_cheat_rules(
        damage_events=8,
        accuracy=0.50,
        headshot_rate=0.45,
        mean_reaction_ms=300.0,
        pre_aim_ratio=0.40,
        reports_received=3,
        thresholds=defaults,
    )
    assert everything == (
        True,
        True,
        True,
        True,
        [
            "aim:accuracy",
            "aim:headshot",
            "aim:reaction",
            "info:pre_aim",
            "info:reaction",
            "reported",
        ],
    )


def test_postgres_upsert_sql_uses_keys_and_latest_condition() -> None:
    ccu_sql = upsert_sql(
        LIVE_CCU_TABLE,
        GOLD_COLUMNS[LIVE_CCU_TABLE],
        SERVING_PRIMARY_KEYS[LIVE_CCU_TABLE],
    )
    assert ccu_sql.startswith(
        "INSERT INTO serving.live_ccu_1m (window_start, window_end"
    )
    assert (
        "ON CONFLICT (window_start, region, platform) DO UPDATE SET"
        in ccu_sql
    )
    assert "window_start = EXCLUDED.window_start" not in ccu_sql
    assert "updated_at = EXCLUDED.updated_at" in ccu_sql

    revenue_sql = upsert_sql(
        LIVE_REVENUE_TABLE,
        GOLD_COLUMNS[LIVE_REVENUE_TABLE],
        SERVING_PRIMARY_KEYS[LIVE_REVENUE_TABLE],
    )
    assert revenue_sql.startswith(
        "INSERT INTO serving.live_revenue_1m (window_start, window_end"
    )
    assert (
        "ON CONFLICT (window_start, region, platform, currency) "
        "DO UPDATE SET"
    ) in revenue_sql
    assert "net_revenue_cents = EXCLUDED.net_revenue_cents" in revenue_sql

    anti_cheat_sql = upsert_sql(
        ANTI_CHEAT_TABLE,
        GOLD_COLUMNS[ANTI_CHEAT_TABLE],
        SERVING_PRIMARY_KEYS[ANTI_CHEAT_TABLE],
        conflict_condition=SERVING_CONFLICT_CONDITIONS[ANTI_CHEAT_TABLE],
    )
    assert "ON CONFLICT (player_id) DO UPDATE SET" in anti_cheat_sql
    assert (
        "WHERE EXCLUDED.window_start >= serving.anti_cheat_flags.window_start"
        in anti_cheat_sql
    )

    only_keys = upsert_sql(
        "example", ("a", "b"), ("a", "b")
    )
    assert only_keys.endswith("ON CONFLICT (a, b) DO NOTHING")
    with pytest.raises(ValueError, match="primary key columns"):
        upsert_sql("example", ("a",), ("missing",))
    with pytest.raises(ValueError, match="unique"):
        upsert_sql("example", ("a", "a"), ("a",))
    with pytest.raises(ValueError, match="empty"):
        upsert_sql("example", (), ("a",))


def test_normalize_row_value_attaches_utc_to_naive_timestamps() -> None:
    naive = datetime(2026, 1, 5, 18, 0)
    aware = naive.replace(tzinfo=UTC)

    assert normalize_row_value(naive) == aware
    assert normalize_row_value(aware) == aware
    assert normalize_row_value("value") == "value"


def test_reconciliation_helpers_compare_keys_tolerance_and_latest() -> None:
    expected = [
        _sample_row(
            LIVE_CCU_TABLE,
            window_start=BASE_TIME,
            region="smoke",
            platform="pc",
            active_sessions=10,
            updated_at=BASE_TIME,
        ),
        _sample_row(
            LIVE_CCU_TABLE,
            window_start=BASE_TIME,
            region="eu",
            platform="pc",
            active_sessions=4,
            updated_at=BASE_TIME,
        ),
    ]
    actual = [dict(row) for row in expected]
    actual[0]["active_sessions"] = 11
    actual[1]["updated_at"] = BASE_TIME + timedelta(seconds=5)
    comparison = compare_table_rows(LIVE_CCU_TABLE, expected, actual)
    assert comparison.missing_keys == 0
    assert comparison.extra_keys == 0
    assert comparison.value_mismatches == 1
    assert comparison.sample_mismatches[0]["column"] == "active_sessions"

    missing = compare_table_rows(
        LIVE_CCU_TABLE, expected, actual[:1]
    )
    assert missing.missing_keys == 1
    assert missing.extra_keys == 0

    # Key checksums normalize naive Spark and aware Postgres timestamps.
    aware_rows = [
        {**row, "window_start": row["window_start"].replace(tzinfo=UTC)}
        for row in expected
    ]
    naive_rows = [
        {**row, "window_start": row["window_start"].replace(tzinfo=None)}
        for row in expected
    ]
    assert gold_key_checksum(
        LIVE_CCU_TABLE, aware_rows
    ) == gold_key_checksum(LIVE_CCU_TABLE, naive_rows)
    assert gold_key_checksum(
        LIVE_CCU_TABLE, expected
    ) == gold_key_checksum(LIVE_CCU_TABLE, list(reversed(expected)))
    assert len(gold_row_checksum(LIVE_CCU_TABLE, expected)) == 64

    float_expected = _sample_row(
        LIVE_MATCHMAKING_TABLE,
        window_start=BASE_TIME,
        region="smoke",
        game_id="arena",
        mode="casual_5v5",
        queue_time_p95_ms=100.0,
        updated_at=BASE_TIME,
    )
    float_actual = {
        **float_expected,
        "queue_time_p95_ms": 100.0 + 1e-9,
    }
    assert (
        compare_table_rows(
            LIVE_MATCHMAKING_TABLE,
            [float_expected],
            [float_actual],
        ).value_mismatches
        == 0
    )
    float_actual["queue_time_p95_ms"] = 101.0
    assert (
        compare_table_rows(
            LIVE_MATCHMAKING_TABLE,
            [float_expected],
            [float_actual],
        ).value_mismatches
        == 1
    )

    older = _sample_row(
        ANTI_CHEAT_TABLE,
        window_start=BASE_TIME - timedelta(hours=1),
        player_id="player-1",
        flagged=False,
        flag_reasons=[],
        updated_at=BASE_TIME,
    )
    newer = _sample_row(
        ANTI_CHEAT_TABLE,
        window_start=BASE_TIME,
        player_id="player-1",
        flagged=True,
        flag_reasons=["reported"],
        updated_at=BASE_TIME,
    )
    other = _sample_row(
        ANTI_CHEAT_TABLE,
        window_start=BASE_TIME,
        player_id="player-2",
        flagged=True,
        flag_reasons=["aim:accuracy"],
        updated_at=BASE_TIME,
    )
    latest = latest_anti_cheat_rows([older, newer, other])
    assert [row["player_id"] for row in latest] == ["player-1", "player-2"]
    assert latest[0]["window_start"] == BASE_TIME.isoformat()
    assert latest[0]["flagged"] is True
    assert wire_row(newer)["window_start"] == BASE_TIME.isoformat()


def test_gold_stream_argument_defaults_and_validation() -> None:
    args = _parse_args([])
    assert args.targets == list(GOLD_TABLES)
    assert args.window_duration == "1 minute"
    assert args.feature_window == "1 hour"
    assert args.thresholds == AntiCheatThresholds()
    assert args.serving_schema_sql.endswith(
        "scripts/postgres_serving_schema.sql"
    )

    selected = _parse_args(
        [
            "--target",
            ANTI_CHEAT_TABLE,
            "--target",
            ANTI_CHEAT_TABLE,
            "--once",
        ]
    )
    assert selected.targets == [ANTI_CHEAT_TABLE]
    assert selected.once

    with pytest.raises(SystemExit):
        _parse_args(["--aim-accuracy-threshold", "1.5"])
    with pytest.raises(SystemExit):
        _parse_args(["--window-duration", "nonsense"])
    with pytest.raises(SystemExit):
        _parse_args(["--min-damage-events", "-1"])
