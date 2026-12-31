"""Tests for batch Gold contracts, comparisons, and maintenance registry."""

from __future__ import annotations

from datetime import UTC, date, datetime

import pytest

from spark.batch.batch_comparison import (
    batch_business_columns,
    batch_key_checksum,
    batch_row_checksum,
    compare_batch_rows,
)
from spark.batch.batch_gold_model import (
    BATCH_AUDIT_COLUMNS,
    BATCH_GOLD_COLUMNS,
    BATCH_GOLD_DDL,
    BATCH_GOLD_SCHEMAS,
    BATCH_GOLD_TABLES,
    BATCH_PRIMARY_KEYS,
    MATCHMAKING_QUALITY_DAILY_TABLE,
    MONETIZATION_DAILY_TABLE,
    RETENTION_COHORTS_TABLE,
    STREAMING_BATCH_RECONCILIATION_TABLE,
    batch_gold_paths,
    parse_date_range,
)
from spark.batch.maintenance import maintenance_targets, run_maintenance
from spark.batch.run_batch_gold import main as batch_gold_main
from spark.batch.run_batch_quality import main as quality_main
from spark.batch.run_maintenance import main as maintenance_main
from spark.batch.run_batch_reconciliation import (
    main as reconciliation_main,
)

BASE_DATE = date(2026, 1, 5)


def _sample_row(table: str) -> dict[str, object]:
    row: dict[str, object] = {}
    for schema_field in BATCH_GOLD_SCHEMAS[table].fields:
        name = schema_field.name
        if name == "dt":
            row[name] = BASE_DATE
        elif name in {"updated_at", "checked_at"}:
            row[name] = datetime(2026, 1, 5, 23, 0, tzinfo=UTC)
        elif name in {"region", "platform"}:
            row[name] = "smoke"
        elif name == "currency":
            row[name] = "USD"
        elif name == "game_id":
            row[name] = "arena"
        elif name == "mode":
            row[name] = "casual_5v5"
        elif name == "metric_group":
            row[name] = "revenue"
        elif name == "dimension_key":
            row[name] = "smoke|pc|USD"
        elif name == "metric_name":
            row[name] = "purchase_count"
        elif name == "ranked":
            row[name] = False
        elif name == "passed":
            row[name] = True
        elif name == "max_team_size":
            row[name] = 5
        elif name in {"arpdau_cents", "arppu_cents"}:
            row[name] = 1.0
        elif name in {
            "payer_conversion_rate",
            "refund_rate",
            "refund_amount_rate",
            "d1_retention_rate",
            "d7_retention_rate",
            "d30_retention_rate",
            "queue_time_p50_ms",
            "queue_time_p95_ms",
            "queue_time_max_ms",
            "matches_start_rate",
            "matches_completion_rate",
            "match_duration_p50_ms",
            "match_duration_p95_ms",
            "batch_value",
            "streaming_value",
            "absolute_delta",
            "tolerance",
        }:
            row[name] = 0.0
        else:
            row[name] = 1
    return row


def test_batch_tables_schemas_keys_and_paths_are_consistent() -> None:
    assert BATCH_GOLD_TABLES == (
        RETENTION_COHORTS_TABLE,
        MONETIZATION_DAILY_TABLE,
        MATCHMAKING_QUALITY_DAILY_TABLE,
        STREAMING_BATCH_RECONCILIATION_TABLE,
    )
    forbidden = {
        "true_skill",
        "activity_tier",
        "lifetime_days",
        "cheater_type",
        "cheat_intensity",
    }
    paths = []
    for table in BATCH_GOLD_TABLES:
        path = batch_gold_paths(table)
        paths.append(path.gold)
        assert path.gold == f"s3a://gold/{table}"
        assert BATCH_PRIMARY_KEYS[table][0] == "dt"
        assert set(BATCH_PRIMARY_KEYS[table]) <= set(
            BATCH_GOLD_COLUMNS[table]
        )
        assert BATCH_AUDIT_COLUMNS[table] == (
            ("checked_at",)
            if table == STREAMING_BATCH_RECONCILIATION_TABLE
            else ("updated_at",)
        )
        assert isinstance(BATCH_AUDIT_COLUMNS[table], tuple)
        assert set(BATCH_GOLD_COLUMNS[table]).isdisjoint(forbidden)
        assert f"`{BATCH_PRIMARY_KEYS[table][0]}` DATE" in BATCH_GOLD_DDL[
            table
        ]
    assert len(paths) == len(set(paths))
    with pytest.raises(ValueError, match="unknown batch Gold table"):
        batch_gold_paths("missing")


def test_parse_date_range_validates_bounds() -> None:
    parsed = parse_date_range("2026-01-05", "2026-01-07")
    assert parsed.start == date(2026, 1, 5)
    assert parsed.end == date(2026, 1, 7)
    assert parsed.dates() == (
        date(2026, 1, 5),
        date(2026, 1, 6),
        date(2026, 1, 7),
    )
    assert parsed.includes(date(2026, 1, 7))
    assert not parsed.includes(date(2026, 1, 8))
    with pytest.raises(ValueError, match="is after"):
        parse_date_range("2026-01-06", "2026-01-05")
    with pytest.raises(ValueError, match="invalid start_date"):
        parse_date_range("not-a-date", "2026-01-05")


def test_batch_comparison_uses_business_columns_and_keys() -> None:
    table = MONETIZATION_DAILY_TABLE
    row = _sample_row(table)
    assert "updated_at" not in batch_business_columns(table)
    second = {**row, "region": "na-east", "currency": "EUR"}
    assert batch_key_checksum(table, [row, second]) == batch_key_checksum(
        table, [second, row]
    )
    changed_audit = {**row, "updated_at": datetime(2026, 2, 1, tzinfo=UTC)}
    assert batch_row_checksum(table, [row]) == batch_row_checksum(
        table, [changed_audit]
    )
    changed_value = {**row, "purchase_count": 2}
    assert batch_row_checksum(table, [row]) != batch_row_checksum(
        table, [changed_value]
    )
    comparison = compare_batch_rows(
        table, [row, second], [changed_value]
    )
    assert comparison.missing_keys == 1
    assert comparison.extra_keys == 0
    assert comparison.value_mismatches == 1
    assert comparison.sample_mismatches[0]["column"] == "purchase_count"


def test_maintenance_registry_covers_existing_layers_without_checkpoints() -> None:
    targets = maintenance_targets()
    keys = [target.key for target in targets]
    paths = [target.path for target in targets]
    assert len(keys) == len(set(keys))
    assert len(paths) == len(set(paths))
    assert "bronze/session_events" in keys
    assert "silver/session_events" in keys
    assert "gold/live_ccu_1m" in keys
    assert "gold/retention_cohorts" in keys
    assert "gold/streaming_batch_reconciliation" in keys
    assert all("checkpoints" not in path for path in paths)
    session = next(t for t in targets if t.key == "silver/session_events")
    assert session.zorder_columns == ("ip_region", "platform")
    with pytest.raises(ValueError, match="at least 168 hours"):
        run_maintenance(None, vacuum_retain_hours=100)  # type: ignore[arg-type]


def test_batch_runners_reject_invalid_dates_and_retention_before_spark(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert batch_gold_main(
        ["--start-date", "2026-01-06", "--end-date", "2026-01-05"]
    ) == 2
    assert "is after" in capsys.readouterr().err
    assert quality_main(
        ["--start-date", "bad", "--end-date", "2026-01-05"]
    ) == 2
    assert "invalid start_date" in capsys.readouterr().err
    assert reconciliation_main(
        [
            "--start-date",
            "2026-01-05",
            "--end-date",
            "2026-01-05",
            "--tolerance",
            "-1",
        ]
    ) == 2
    assert "tolerance" in capsys.readouterr().err
    assert maintenance_main(["--vacuum-retain-hours", "24"]) == 2
    assert "at least 168" in capsys.readouterr().err
