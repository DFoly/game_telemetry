"""Quality gates for batch Gold tables and streaming reconciliation."""

from __future__ import annotations

import math
from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import date, datetime
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from generators.contracts import (
    MATCH_TOPIC,
    PURCHASES_TOPIC,
    SESSION_TOPIC,
)
from spark.batch.batch_gold import range_filter
from spark.batch.batch_gold_model import (
    BATCH_DAILY_TABLES,
    BATCH_GOLD_COLUMNS,
    BATCH_GOLD_SCHEMAS,
    BATCH_PRIMARY_KEYS,
    DEFAULT_GOLD_ROOT,
    DEFAULT_SILVER_ROOT,
    FORBIDDEN_TRUTH_COLUMNS,
    MATCHMAKING_QUALITY_DAILY_TABLE,
    MONETIZATION_DAILY_TABLE,
    RETENTION_COHORTS_TABLE,
    STREAMING_BATCH_RECONCILIATION_TABLE,
    DateRange,
    batch_gold_paths,
)
from spark.streaming.silver_model import silver_paths
from spark.utils.delta import read_delta
from spark.utils.fs import path_exists
from spark.utils.schema import schema_matches

FLOAT_TOLERANCE = 1e-6


def _approx_equal(left: Any, right: Any) -> bool:
    if left is None or right is None:
        return left is right
    return math.isclose(
        float(left), float(right), rel_tol=FLOAT_TOLERANCE, abs_tol=FLOAT_TOLERANCE
    )


def _row_label(table: str, key_columns: Sequence[str], row: Mapping[str, Any]) -> str:
    values = "|".join(str(row.get(column)) for column in key_columns)
    return f"{table}[{values}]"


def _non_negative(
    issues: list[str],
    row_label: str,
    row: Mapping[str, Any],
    columns: Sequence[str],
) -> None:
    for column in columns:
        value = row.get(column)
        if value is not None and float(value) < 0:
            issues.append(f"{row_label}: {column} is negative ({value})")


def _rate_in_unit_interval(
    issues: list[str],
    row_label: str,
    row: Mapping[str, Any],
    columns: Sequence[str],
) -> None:
    for column in columns:
        value = row.get(column)
        if value is not None and not (0.0 <= float(value) <= 1.0):
            issues.append(
                f"{row_label}: {column} is outside [0, 1] ({value})"
            )


def _check_ratio(
    issues: list[str],
    row_label: str,
    row: Mapping[str, Any],
    *,
    rate_column: str,
    numerator_column: str,
    denominator_column: str,
) -> None:
    denominator = row.get(denominator_column)
    numerator = row.get(numerator_column)
    rate = row.get(rate_column)
    if denominator is None:
        issues.append(f"{row_label}: {denominator_column} is null")
        return
    if float(denominator) == 0:
        if rate is not None:
            issues.append(
                f"{row_label}: {rate_column} must be null when "
                f"{denominator_column} is zero"
            )
        return
    expected = float(numerator or 0) / float(denominator)
    if rate is None:
        issues.append(
            f"{row_label}: {rate_column} is null when "
            f"{denominator_column} is non-zero"
        )
    elif not _approx_equal(rate, expected):
        issues.append(
            f"{row_label}: {rate_column}={rate} != {expected}"
        )


def _check_non_negative_column(
    issues: list[str], row_label: str, row: Mapping[str, Any], column: str
) -> None:
    value = row.get(column)
    if value is not None and float(value) < 0:
        issues.append(f"{row_label}: {column} is negative ({value})")


def _check_optional_rate_rule(
    issues: list[str],
    row_label: str,
    row: Mapping[str, Any],
    *,
    retained_column: str,
    rate_column: str,
    cohort_column: str,
) -> None:
    retained = row.get(retained_column)
    rate = row.get(rate_column)
    cohort = row.get(cohort_column)
    if retained is None:
        if rate is not None:
            issues.append(
                f"{row_label}: {rate_column} must be null when "
                f"{retained_column} is null"
            )
        return
    if cohort is None or float(cohort) <= 0:
        if rate is not None:
            issues.append(
                f"{row_label}: {rate_column} must be null when "
                f"{cohort_column} is zero"
            )
        return
    expected = float(retained) / float(cohort)
    if rate is None:
        issues.append(
            f"{row_label}: {rate_column} is null when "
            f"{retained_column} is present"
        )
    elif not _approx_equal(rate, expected):
        issues.append(f"{row_label}: {rate_column}={rate} != {expected}")


def _validate_retention(issues: list[str], rows: Sequence[Mapping[str, Any]]) -> None:
    keys = BATCH_PRIMARY_KEYS[RETENTION_COHORTS_TABLE]
    for row in rows:
        label = _row_label(RETENTION_COHORTS_TABLE, keys, row)
        _non_negative(issues, label, row, ("cohort_players",))
        cohort = row.get("cohort_players")
        for horizon in (1, 7, 30):
            retained_column = f"d{horizon}_retained"
            rate_column = f"d{horizon}_retention_rate"
            retained = row.get(retained_column)
            if retained is not None:
                _check_non_negative_column(
                    issues, label, row, retained_column
                )
                if cohort is not None and float(retained) > float(cohort):
                    issues.append(
                        f"{label}: {retained_column}={retained} exceeds "
                        f"cohort_players={cohort}"
                    )
            _check_optional_rate_rule(
                issues,
                label,
                row,
                retained_column=retained_column,
                rate_column=rate_column,
                cohort_column="cohort_players",
            )
            _rate_in_unit_interval(issues, label, row, (rate_column,))


def _validate_monetization(
    issues: list[str], rows: Sequence[Mapping[str, Any]]
) -> None:
    keys = BATCH_PRIMARY_KEYS[MONETIZATION_DAILY_TABLE]
    for row in rows:
        label = _row_label(MONETIZATION_DAILY_TABLE, keys, row)
        _non_negative(
            issues,
            label,
            row,
            (
                "active_players",
                "paying_players",
                "purchase_count",
                "refund_count",
                "gross_revenue_cents",
                "refund_amount_cents",
            ),
        )
        gross = row.get("gross_revenue_cents")
        refund_amount = row.get("refund_amount_cents")
        net = row.get("net_revenue_cents")
        if (
            gross is not None
            and refund_amount is not None
            and net is not None
            and int(net) != int(gross) - int(refund_amount)
        ):
            issues.append(
                f"{label}: net_revenue_cents={net} != "
                f"gross_revenue_cents - refund_amount_cents "
                f"({int(gross) - int(refund_amount)})"
            )
        _check_ratio(
            issues,
            label,
            row,
            rate_column="arpdau_cents",
            numerator_column="net_revenue_cents",
            denominator_column="active_players",
        )
        _check_ratio(
            issues,
            label,
            row,
            rate_column="arppu_cents",
            numerator_column="gross_revenue_cents",
            denominator_column="paying_players",
        )
        _check_ratio(
            issues,
            label,
            row,
            rate_column="payer_conversion_rate",
            numerator_column="paying_players",
            denominator_column="active_players",
        )
        _check_ratio(
            issues,
            label,
            row,
            rate_column="refund_rate",
            numerator_column="refund_count",
            denominator_column="purchase_count",
        )
        _check_ratio(
            issues,
            label,
            row,
            rate_column="refund_amount_rate",
            numerator_column="refund_amount_cents",
            denominator_column="gross_revenue_cents",
        )
        _rate_in_unit_interval(
            issues,
            label,
            row,
            (
                "payer_conversion_rate",
                "refund_rate",
                "refund_amount_rate",
            ),
        )


def _validate_percentiles(
    issues: list[str],
    label: str,
    row: Mapping[str, Any],
    *,
    sample_column: str,
    percentile_columns: Sequence[str],
) -> None:
    samples = row.get(sample_column)
    values = [row.get(column) for column in percentile_columns]
    if samples is None:
        issues.append(f"{label}: {sample_column} is null")
        return
    if float(samples) == 0:
        if any(value is not None for value in values):
            issues.append(
                f"{label}: percentiles must be null when {sample_column} is zero"
            )
        return
    for column, value in zip(percentile_columns, values, strict=True):
        if value is None:
            issues.append(
                f"{label}: {column} is null when {sample_column} is non-zero"
            )
        elif float(value) < 0:
            issues.append(f"{label}: {column} is negative ({value})")
    if all(value is not None for value in values):
        numbers = [float(value) for value in values]
        if numbers != sorted(numbers):
            issues.append(
                f"{label}: percentiles are not ordered {tuple(numbers)}"
            )


def _validate_matchmaking(
    issues: list[str], rows: Sequence[Mapping[str, Any]]
) -> None:
    keys = BATCH_PRIMARY_KEYS[MATCHMAKING_QUALITY_DAILY_TABLE]
    for row in rows:
        label = _row_label(MATCHMAKING_QUALITY_DAILY_TABLE, keys, row)
        _non_negative(
            issues,
            label,
            row,
            (
                "queue_joined",
                "matches_found",
                "matches_started",
                "matches_ended",
                "queue_time_samples",
            ),
        )
        if (
            row.get("max_team_size") is not None
            and int(row["max_team_size"]) <= 0
        ):
            issues.append(
                f"{label}: max_team_size is not positive "
                f"({row['max_team_size']})"
            )
        _validate_percentiles(
            issues,
            label,
            row,
            sample_column="queue_time_samples",
            percentile_columns=(
                "queue_time_p50_ms",
                "queue_time_p95_ms",
                "queue_time_max_ms",
            ),
        )
        ended = row.get("matches_ended")
        duration_values = (
            row.get("match_duration_p50_ms"),
            row.get("match_duration_p95_ms"),
        )
        if ended is not None and float(ended) == 0:
            if any(value is not None for value in duration_values):
                issues.append(
                    f"{label}: duration percentiles must be null when "
                    "matches_ended is zero"
                )
        elif ended is not None:
            for column, value in zip(
                ("match_duration_p50_ms", "match_duration_p95_ms"),
                duration_values,
                strict=True,
            ):
                if value is None:
                    issues.append(
                        f"{label}: {column} is null when matches_ended is non-zero"
                    )
                elif float(value) < 0:
                    issues.append(f"{label}: {column} is negative ({value})")
            if all(value is not None for value in duration_values):
                if float(duration_values[0]) > float(duration_values[1]):
                    issues.append(
                        f"{label}: duration percentiles are not ordered "
                        f"{duration_values}"
                    )
        _check_ratio(
            issues,
            label,
            row,
            rate_column="matches_start_rate",
            numerator_column="matches_started",
            denominator_column="matches_found",
        )
        _check_ratio(
            issues,
            label,
            row,
            rate_column="matches_completion_rate",
            numerator_column="matches_ended",
            denominator_column="matches_started",
        )
        _rate_in_unit_interval(
            issues,
            label,
            row,
            ("matches_start_rate", "matches_completion_rate"),
        )


def _validate_reconciliation_row(
    issues: list[str], row: Mapping[str, Any]
) -> None:
    keys = BATCH_PRIMARY_KEYS[STREAMING_BATCH_RECONCILIATION_TABLE]
    label = _row_label(STREAMING_BATCH_RECONCILIATION_TABLE, keys, row)
    tolerance = row.get("tolerance")
    if tolerance is None or float(tolerance) < 0:
        issues.append(f"{label}: tolerance must be non-negative")
        return
    batch_value = row.get("batch_value")
    streaming_value = row.get("streaming_value")
    absolute_delta = row.get("absolute_delta")
    passed = row.get("passed")
    if batch_value is None or streaming_value is None or absolute_delta is None:
        issues.append(f"{label}: reconciliation values must not be null")
        return
    expected_delta = float(batch_value) - float(streaming_value)
    if not _approx_equal(absolute_delta, expected_delta):
        issues.append(
            f"{label}: absolute_delta={absolute_delta} != {expected_delta}"
        )
    expected_passed = abs(expected_delta) <= float(tolerance)
    if passed is not expected_passed:
        issues.append(
            f"{label}: passed={passed} != expected {expected_passed}"
        )


def validate_table_rows(
    table: str,
    columns: Sequence[str],
    rows: Sequence[Mapping[str, Any]],
    *,
    date_range: DateRange | None = None,
) -> list[str]:
    """Validate column order, key integrity, date range and table invariants."""

    issues: list[str] = []
    expected_columns = BATCH_GOLD_COLUMNS[table]
    if tuple(columns) != expected_columns:
        issues.append(
            f"{table}: columns {tuple(columns)} != expected {expected_columns}"
        )
        return issues
    forbidden = sorted(set(columns) & FORBIDDEN_TRUTH_COLUMNS)
    if forbidden:
        issues.append(f"{table}: hidden truth columns present: {forbidden}")

    keys = BATCH_PRIMARY_KEYS[table]
    null_key_rows = 0
    key_counts: Counter[tuple[Any, ...]] = Counter()
    for row in rows:
        key = tuple(row.get(column) for column in keys)
        if any(value is None for value in key):
            null_key_rows += 1
        key_counts[key] += 1
        if date_range is not None:
            dt = row.get("dt")
            if isinstance(dt, datetime):
                dt = dt.date()
            if not isinstance(dt, date) or not date_range.includes(dt):
                issues.append(
                    f"{table}: row has dt outside requested range: {dt}"
                )
    if null_key_rows:
        issues.append(f"{table}: {null_key_rows} null primary keys")
    duplicates = sum(count - 1 for count in key_counts.values() if count > 1)
    if duplicates:
        issues.append(f"{table}: {duplicates} duplicate primary keys")

    if table == RETENTION_COHORTS_TABLE:
        _validate_retention(issues, rows)
    elif table == MONETIZATION_DAILY_TABLE:
        _validate_monetization(issues, rows)
    elif table == MATCHMAKING_QUALITY_DAILY_TABLE:
        _validate_matchmaking(issues, rows)
    elif table == STREAMING_BATCH_RECONCILIATION_TABLE:
        for row in rows:
            _validate_reconciliation_row(issues, row)
    return issues


def reconciliation_failure_issues(
    rows: Sequence[Mapping[str, Any]],
) -> list[str]:
    """Return one readable issue per failed streaming-vs-batch comparison."""

    issues: list[str] = []
    for row in rows:
        if row.get("passed") is True:
            continue
        issues.append(
            "failed reconciliation "
            f"{row.get('metric_group')}/{row.get('dimension_key')}/"
            f"{row.get('metric_name')}: batch={row.get('batch_value')} "
            f"streaming={row.get('streaming_value')} "
            f"delta={row.get('absolute_delta')} "
            f"tolerance={row.get('tolerance')}"
        )
    return issues


def _collect_rows(frame: DataFrame) -> list[dict[str, Any]]:
    return [row.asDict(recursive=True) for row in frame.collect()]


def _expected_source_dates(
    spark: SparkSession,
    table: str,
    date_range: DateRange,
    *,
    silver_root: str,
) -> set[date]:
    def silver(topic: str) -> DataFrame:
        return read_delta(
            spark, silver_paths(topic, silver_root=silver_root).silver
        )

    if table == RETENTION_COHORTS_TABLE:
        first_logins = (
            silver(SESSION_TOPIC)
            .filter(F.col("event_type") == "login")
            .groupBy("player_id")
            .agg(F.min("event_time").alias("first_event_time"))
            .select(F.to_date("first_event_time").alias("dt"))
        )
        dates_frame = first_logins.filter(range_filter("dt", date_range))
    elif table == MONETIZATION_DAILY_TABLE:
        dates_frame = silver(PURCHASES_TOPIC).select(
            F.to_date("event_time").alias("dt")
        ).filter(range_filter("dt", date_range))
    elif table == MATCHMAKING_QUALITY_DAILY_TABLE:
        dates_frame = silver(MATCH_TOPIC).select(
            F.to_date("event_time").alias("dt")
        ).filter(range_filter("dt", date_range))
    else:
        raise ValueError(f"table has no Silver source dates: {table!r}")
    return {
        row["dt"]
        for row in dates_frame.distinct().collect()
        if row["dt"] is not None
    }


def _check_table(
    spark: SparkSession,
    table: str,
    date_range: DateRange,
    *,
    gold_root: str,
    silver_root: str | None,
) -> list[str]:
    issues: list[str] = []
    paths = batch_gold_paths(table, gold_root=gold_root)
    if not path_exists(spark, paths.gold):
        return [f"{table}: table does not exist at {paths.gold}"]
    frame = read_delta(spark, paths.gold)
    if not schema_matches(frame.schema, BATCH_GOLD_SCHEMAS[table]):
        issues.append(
            f"{table}: schema {frame.schema.simpleString()} != expected "
            f"{BATCH_GOLD_SCHEMAS[table].simpleString()}"
        )
    scoped = frame.filter(range_filter("dt", date_range))
    rows = _collect_rows(scoped)
    issues.extend(
        validate_table_rows(
            table,
            tuple(frame.columns),
            rows,
            date_range=date_range,
        )
    )
    if silver_root is not None and table in BATCH_DAILY_TABLES:
        expected_dates = _expected_source_dates(
            spark, table, date_range, silver_root=silver_root
        )
        actual_dates = {
            row["dt"].date()
            if isinstance(row["dt"], datetime)
            else row["dt"]
            for row in rows
            if row.get("dt") is not None
        }
        for missing in sorted(expected_dates - actual_dates):
            issues.append(
                f"{table}: no rows for source-active date {missing}"
            )
        for unexpected in sorted(actual_dates - expected_dates):
            issues.append(
                f"{table}: rows for date without Silver source events "
                f"{unexpected}"
            )
    return issues


def _check_reconciliation(
    spark: SparkSession,
    date_range: DateRange,
    *,
    gold_root: str,
) -> list[str]:
    issues = _check_table(
        spark,
        STREAMING_BATCH_RECONCILIATION_TABLE,
        date_range,
        gold_root=gold_root,
        silver_root=None,
    )
    paths = batch_gold_paths(
        STREAMING_BATCH_RECONCILIATION_TABLE, gold_root=gold_root
    )
    if not path_exists(spark, paths.gold):
        return issues
    rows = _collect_rows(
        read_delta(spark, paths.gold).filter(
            range_filter("dt", date_range)
        )
    )
    batch_has_rows = False
    for table in BATCH_DAILY_TABLES:
        batch_path = batch_gold_paths(table, gold_root=gold_root).gold
        if path_exists(spark, batch_path):
            if (
                read_delta(spark, batch_path)
                .filter(range_filter("dt", date_range))
                .limit(1)
                .count()
            ):
                batch_has_rows = True
                break
    if batch_has_rows and not rows:
        issues.append(
            "streaming_batch_reconciliation: no rows for requested range"
        )
    issues.extend(reconciliation_failure_issues(rows))
    return issues


def run_batch_quality(
    spark: SparkSession,
    date_range: DateRange,
    *,
    scope: str = "all",
    gold_root: str = DEFAULT_GOLD_ROOT,
    silver_root: str = DEFAULT_SILVER_ROOT,
) -> dict[str, Any]:
    """Run quality gates for batch tables and/or reconciliation results."""

    if scope not in {"batch", "reconciliation", "all"}:
        raise ValueError(
            f"invalid quality scope {scope!r}; expected batch, "
            "reconciliation, or all"
        )
    issues: list[str] = []
    checked: list[str] = []
    if scope in {"batch", "all"}:
        for table in BATCH_DAILY_TABLES:
            checked.append(table)
            issues.extend(
                _check_table(
                    spark,
                    table,
                    date_range,
                    gold_root=gold_root,
                    silver_root=silver_root,
                )
            )
    if scope in {"reconciliation", "all"}:
        checked.append(STREAMING_BATCH_RECONCILIATION_TABLE)
        issues.extend(
            _check_reconciliation(
                spark, date_range, gold_root=gold_root
            )
        )
    return {
        "start_date": date_range.start.isoformat(),
        "end_date": date_range.end.isoformat(),
        "scope": scope,
        "tables": checked,
        "passed": not issues,
        "issues": issues,
    }


__all__ = [
    "FLOAT_TOLERANCE",
    "reconciliation_failure_issues",
    "run_batch_quality",
    "validate_table_rows",
]
