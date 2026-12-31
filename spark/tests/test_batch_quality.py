"""Pure tests for batch Gold quality-gate validation rules."""

from __future__ import annotations

from datetime import date
from typing import Any

from spark.batch.batch_gold_model import (
    BATCH_GOLD_COLUMNS,
    MATCHMAKING_QUALITY_DAILY_TABLE,
    MONETIZATION_DAILY_TABLE,
    RETENTION_COHORTS_TABLE,
    STREAMING_BATCH_RECONCILIATION_TABLE,
    parse_date_range,
)
from spark.batch.batch_quality import (
    reconciliation_failure_issues,
    validate_table_rows,
)

DT = date(2026, 1, 5)
RANGE = parse_date_range("2026-01-05", "2026-01-05")


def _retention_row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "dt": DT,
        "region": "smoke",
        "platform": "pc",
        "cohort_players": 10,
        "d1_retained": 5,
        "d7_retained": None,
        "d30_retained": None,
        "d1_retention_rate": 0.5,
        "d7_retention_rate": None,
        "d30_retention_rate": None,
        "updated_at": None,
    }
    row.update(overrides)
    return row


def _monetization_row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "dt": DT,
        "region": "smoke",
        "platform": "pc",
        "currency": "USD",
        "active_players": 10,
        "paying_players": 5,
        "purchase_count": 4,
        "refund_count": 2,
        "gross_revenue_cents": 1000,
        "refund_amount_cents": 200,
        "net_revenue_cents": 800,
        "arpdau_cents": 80.0,
        "arppu_cents": 200.0,
        "payer_conversion_rate": 0.5,
        "refund_rate": 0.5,
        "refund_amount_rate": 0.2,
        "updated_at": None,
    }
    row.update(overrides)
    return row


def _matchmaking_row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "dt": DT,
        "region": "smoke",
        "game_id": "arena",
        "mode": "casual_5v5",
        "ranked": False,
        "max_team_size": 5,
        "queue_joined": 10,
        "matches_found": 4,
        "matches_started": 3,
        "matches_ended": 2,
        "queue_time_samples": 4,
        "queue_time_p50_ms": 100.0,
        "queue_time_p95_ms": 200.0,
        "queue_time_max_ms": 250.0,
        "matches_start_rate": 0.75,
        "matches_completion_rate": 2 / 3,
        "match_duration_p50_ms": 1000.0,
        "match_duration_p95_ms": 2000.0,
        "updated_at": None,
    }
    row.update(overrides)
    return row


def _reconciliation_row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "dt": DT,
        "metric_group": "revenue",
        "dimension_key": "smoke|pc|USD",
        "metric_name": "purchase_count",
        "batch_value": 10.0,
        "streaming_value": 10.0,
        "absolute_delta": 0.0,
        "tolerance": 0.0,
        "passed": True,
        "checked_at": None,
    }
    row.update(overrides)
    return row


def _validate(table: str, rows: list[dict[str, Any]]) -> list[str]:
    return validate_table_rows(
        table,
        BATCH_GOLD_COLUMNS[table],
        rows,
        date_range=RANGE,
    )


def test_valid_rows_pass_every_table() -> None:
    assert _validate(RETENTION_COHORTS_TABLE, [_retention_row()]) == []
    assert _validate(
        MONETIZATION_DAILY_TABLE, [_monetization_row()]
    ) == []
    assert _validate(
        MATCHMAKING_QUALITY_DAILY_TABLE, [_matchmaking_row()]
    ) == []
    assert _validate(
        STREAMING_BATCH_RECONCILIATION_TABLE, [_reconciliation_row()]
    ) == []


def test_generic_schema_key_and_date_checks() -> None:
    table = MONETIZATION_DAILY_TABLE
    columns = list(BATCH_GOLD_COLUMNS[table])[:-1]
    issues = validate_table_rows(
        table, columns, [_monetization_row()], date_range=RANGE
    )
    assert any("columns" in issue for issue in issues)

    duplicate_issues = _validate(
        table, [_monetization_row(), _monetization_row()]
    )
    assert any("duplicate primary keys" in issue for issue in duplicate_issues)

    null_key_issues = _validate(
        table, [_monetization_row(region=None)]
    )
    assert any("null primary keys" in issue for issue in null_key_issues)

    outside_issues = _validate(
        table, [_monetization_row(dt=date(2026, 1, 6))]
    )
    assert any("outside requested range" in issue for issue in outside_issues)


def test_retention_invariants() -> None:
    issues = _validate(
        RETENTION_COHORTS_TABLE,
        [
            _retention_row(
                cohort_players=2,
                d1_retained=3,
                d1_retention_rate=1.5,
            )
        ],
    )
    joined = "\n".join(issues)
    assert "exceeds cohort_players" in joined
    assert "outside [0, 1]" in joined

    issues = _validate(
        RETENTION_COHORTS_TABLE,
        [_retention_row(cohort_players=-1, d1_retained=None, d1_retention_rate=0.5)],
    )
    joined = "\n".join(issues)
    assert "cohort_players is negative" in joined
    assert "must be null when d1_retained is null" in joined

    issues = _validate(
        RETENTION_COHORTS_TABLE,
        [_retention_row(d1_retained=5, d1_retention_rate=None)],
    )
    assert any("d1_retention_rate is null" in issue for issue in issues)


def test_monetization_invariants() -> None:
    issues = _validate(
        MONETIZATION_DAILY_TABLE,
        [
            _monetization_row(
                purchase_count=-1,
                net_revenue_cents=999,
                arpdau_cents=None,
                arppu_cents=None,
                payer_conversion_rate=None,
                refund_rate=2.0,
                refund_amount_rate=None,
            )
        ],
    )
    joined = "\n".join(issues)
    assert "purchase_count is negative" in joined
    assert "net_revenue_cents=999" in joined
    assert "arpdau_cents is null" in joined
    assert "arppu_cents is null" in joined
    assert "payer_conversion_rate is null" in joined
    assert "refund_rate is outside [0, 1]" in joined
    assert "refund_amount_rate is null" in joined

    zero_denominator = _validate(
        MONETIZATION_DAILY_TABLE,
        [
            _monetization_row(
                active_players=0,
                paying_players=0,
                purchase_count=0,
                gross_revenue_cents=0,
                refund_count=0,
                refund_amount_cents=0,
                net_revenue_cents=0,
                arpdau_cents=10.0,
                arppu_cents=10.0,
                payer_conversion_rate=0.5,
                refund_rate=0.1,
                refund_amount_rate=0.1,
            )
        ],
    )
    joined = "\n".join(zero_denominator)
    assert "arpdau_cents must be null when active_players is zero" in joined
    assert "arppu_cents must be null when paying_players is zero" in joined
    assert "refund_rate must be null when purchase_count is zero" in joined
    assert "refund_amount_rate must be null when gross_revenue_cents is zero" in joined


def test_matchmaking_invariants() -> None:
    issues = _validate(
        MATCHMAKING_QUALITY_DAILY_TABLE,
        [
            _matchmaking_row(
                queue_joined=-1,
                matches_started=5,
                matches_found=4,
                queue_time_samples=4,
                queue_time_p50_ms=300.0,
                queue_time_p95_ms=200.0,
                queue_time_max_ms=250.0,
                matches_start_rate=None,
                match_duration_p50_ms=None,
                match_duration_p95_ms=2000.0,
            )
        ],
    )
    joined = "\n".join(issues)
    assert "queue_joined is negative" in joined
    assert "percentiles are not ordered" in joined
    assert "matches_start_rate is null" in joined
    assert "match_duration_p50_ms is null" in joined

    out_of_range = _validate(
        MATCHMAKING_QUALITY_DAILY_TABLE,
        [
            _matchmaking_row(
                matches_started=5,
                matches_found=4,
                matches_start_rate=1.5,
            )
        ],
    )
    joined = "\n".join(out_of_range)
    assert "matches_start_rate is outside [0, 1]" in joined
    assert "matches_start_rate=1.5 != 1.25" in joined

    no_samples = _validate(
        MATCHMAKING_QUALITY_DAILY_TABLE,
        [
            _matchmaking_row(
                queue_joined=0,
                matches_found=0,
                matches_started=0,
                matches_ended=0,
                queue_time_samples=0,
                queue_time_p50_ms=0.0,
                queue_time_p95_ms=None,
                queue_time_max_ms=None,
                matches_start_rate=0.1,
                matches_completion_rate=0.1,
                match_duration_p50_ms=1.0,
                match_duration_p95_ms=None,
                max_team_size=0,
            )
        ],
    )
    joined = "\n".join(no_samples)
    assert "percentiles must be null when queue_time_samples is zero" in joined
    assert "duration percentiles must be null when matches_ended is zero" in joined
    assert "matches_start_rate must be null when matches_found is zero" in joined
    assert "max_team_size is not positive" in joined


def test_reconciliation_invariants_and_failure_messages() -> None:
    issues = _validate(
        STREAMING_BATCH_RECONCILIATION_TABLE,
        [
            _reconciliation_row(
                batch_value=10.0,
                streaming_value=8.0,
                absolute_delta=1.0,
                tolerance=0.0,
                passed=True,
            )
        ],
    )
    joined = "\n".join(issues)
    assert "absolute_delta=1.0 != 2.0" in joined
    assert "passed=True != expected False" in joined

    negative_tolerance = _validate(
        STREAMING_BATCH_RECONCILIATION_TABLE,
        [_reconciliation_row(tolerance=-1.0)],
    )
    assert any(
        "tolerance must be non-negative" in issue
        for issue in negative_tolerance
    )

    failure_messages = reconciliation_failure_issues(
        [
            _reconciliation_row(
                metric_name="net_revenue_cents",
                batch_value=100.0,
                streaming_value=90.0,
                absolute_delta=10.0,
                passed=False,
            ),
            _reconciliation_row(),
        ]
    )
    assert failure_messages == [
        "failed reconciliation revenue/smoke|pc|USD/net_revenue_cents: "
        "batch=100.0 streaming=90.0 delta=10.0 tolerance=0.0"
    ]
