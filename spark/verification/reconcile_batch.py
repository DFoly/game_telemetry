"""Spark-side verification for batch Gold tables against Silver."""

from __future__ import annotations

import argparse
import json
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from generators.contracts import MATCH_TOPIC, PURCHASES_TOPIC, SESSION_TOPIC
from spark.batch.batch_comparison import (
    batch_business_columns,
    batch_key_checksum,
    batch_row_checksum,
    compare_batch_rows,
)
from spark.batch.batch_gold import (
    compute_matchmaking_quality_daily,
    compute_monetization_daily,
    compute_retention_cohorts,
    range_filter,
)
from spark.batch.batch_gold_model import (
    BATCH_GOLD_COLUMNS,
    BATCH_GOLD_SCHEMAS,
    BATCH_PRIMARY_KEYS,
    DEFAULT_GOLD_ROOT,
    DEFAULT_SILVER_ROOT,
    FORBIDDEN_TRUTH_COLUMNS,
    MATCHMAKING_QUALITY_DAILY_TABLE,
    MONETIZATION_DAILY_TABLE,
    RETENTION_COHORTS_TABLE,
    STREAMING_BATCH_RECONCILIATION_SCHEMA,
    STREAMING_BATCH_RECONCILIATION_TABLE,
    DateRange,
    batch_gold_paths,
    parse_date_range,
)
from spark.batch.batch_reconciliation import (
    MATCHMAKING_DIMENSION_COLUMNS,
    MATCHMAKING_RECONCILIATION_METRICS,
    REVENUE_DIMENSION_COLUMNS,
    REVENUE_RECONCILIATION_METRICS,
    aggregate_streaming_matchmaking_daily,
    aggregate_streaming_revenue_daily,
    build_reconciliation_rows,
)
from spark.streaming.gold_model import (
    LIVE_MATCHMAKING_SCHEMA,
    LIVE_MATCHMAKING_TABLE,
    LIVE_REVENUE_SCHEMA,
    LIVE_REVENUE_TABLE,
    gold_paths,
)
from spark.streaming.silver_model import silver_paths
from spark.utils.delta import read_delta
from spark.utils.fs import path_exists
from spark.utils.schema import schema_matches
from spark.utils.session import build_spark_session

RESULT_MARKER = "BATCH_VERIFICATION_JSON="
_FIXED_TIMESTAMP = datetime(2026, 1, 1, tzinfo=UTC)


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Recompute batch Gold tables from Silver and compare them with "
            "the Delta batch Gold tables and reconciliation rows."
        )
    )
    parser.add_argument("--start-date", required=True)
    parser.add_argument("--end-date", required=True)
    parser.add_argument("--gold-root", default=DEFAULT_GOLD_ROOT)
    parser.add_argument("--silver-root", default=DEFAULT_SILVER_ROOT)
    return parser.parse_args(argv)


def _collect(frame: DataFrame) -> list[dict[str, Any]]:
    return [row.asDict(recursive=True) for row in frame.collect()]


def _optional_frame(
    spark: SparkSession, path: str, schema
) -> DataFrame:
    if not path_exists(spark, path):
        return spark.createDataFrame([], schema)
    return read_delta(spark, path)


def _table_report(
    spark: SparkSession,
    table: str,
    expected_rows: Sequence[dict[str, Any]],
    date_range: DateRange,
    *,
    gold_root: str,
) -> dict[str, Any]:
    path = batch_gold_paths(table, gold_root=gold_root).gold
    expected_columns = BATCH_GOLD_COLUMNS[table]
    if not path_exists(spark, path):
        return {
            "exists": False,
            "path": path,
            "count": 0,
            "expected_count": len(expected_rows),
            "values_match": False,
        }
    frame = read_delta(spark, path)
    all_rows = _collect(frame)
    actual_rows = _collect(
        frame.filter(range_filter("dt", date_range))
    )
    keys = BATCH_PRIMARY_KEYS[table]
    key_tuples = [
        tuple(str(row.get(column)) for column in keys)
        for row in actual_rows
    ]
    comparison = compare_batch_rows(table, expected_rows, actual_rows)
    business_columns = batch_business_columns(table)
    report = {
        "exists": True,
        "path": path,
        "schema_ok": schema_matches(
            frame.schema, BATCH_GOLD_SCHEMAS[table]
        ),
        "columns": list(frame.columns),
        "expected_columns_ok": tuple(frame.columns) == expected_columns,
        "forbidden_columns": [
            column
            for column in frame.columns
            if column in FORBIDDEN_TRUTH_COLUMNS
        ],
        "count": len(actual_rows),
        "total_count": len(all_rows),
        "rows_outside_range": len(all_rows) - len(actual_rows),
        "expected_count": len(expected_rows),
        "distinct_keys": len(set(key_tuples)),
        "null_keys": sum(
            1
            for row in actual_rows
            if any(row.get(key) is None for key in keys)
        ),
        "duplicate_keys": len(key_tuples) - len(set(key_tuples)),
        "key_checksum": batch_key_checksum(table, actual_rows),
        "expected_key_checksum": batch_key_checksum(table, expected_rows),
        "row_checksum": batch_row_checksum(
            table, actual_rows, columns=business_columns
        ),
        "missing_keys": comparison.missing_keys,
        "extra_keys": comparison.extra_keys,
        "value_mismatches": comparison.value_mismatches,
        "sample_mismatches": list(comparison.sample_mismatches),
        "values_match": (
            comparison.missing_keys == 0
            and comparison.extra_keys == 0
            and comparison.value_mismatches == 0
        ),
    }
    total_columns = {
        RETENTION_COHORTS_TABLE: ("cohort_players",),
        MONETIZATION_DAILY_TABLE: (
            "purchase_count",
            "refund_count",
            "gross_revenue_cents",
            "refund_amount_cents",
            "net_revenue_cents",
        ),
        MATCHMAKING_QUALITY_DAILY_TABLE: (
            "queue_joined",
            "matches_found",
            "matches_started",
            "matches_ended",
            "queue_time_samples",
        ),
    }.get(table)
    if total_columns:
        report["totals"] = {
            column: sum(
                int(row.get(column) or 0) for row in actual_rows
            )
            for column in total_columns
        }
    return report



def run(args: argparse.Namespace) -> dict[str, Any]:
    date_range = parse_date_range(args.start_date, args.end_date)
    spark = build_spark_session("batch-verification")
    try:
        silver_root = args.silver_root
        gold_root = args.gold_root

        def silver(topic: str) -> DataFrame:
            return read_delta(
                spark,
                silver_paths(topic, silver_root=silver_root).silver,
            )

        session_events = silver(SESSION_TOPIC)
        purchases = silver(PURCHASES_TOPIC)
        match_events = silver(MATCH_TOPIC)
        dim_game_modes_path = (
            f"{silver_root.rstrip('/')}/dim_game_modes"
        )
        game_modes = (
            read_delta(spark, dim_game_modes_path)
            if path_exists(spark, dim_game_modes_path)
            else None
        )

        expected_frames = {
            RETENTION_COHORTS_TABLE: compute_retention_cohorts(
                session_events,
                date_range,
                updated_at=_FIXED_TIMESTAMP,
            ),
            MONETIZATION_DAILY_TABLE: compute_monetization_daily(
                purchases,
                session_events,
                date_range,
                updated_at=_FIXED_TIMESTAMP,
            ),
            MATCHMAKING_QUALITY_DAILY_TABLE: (
                compute_matchmaking_quality_daily(
                    match_events,
                    game_modes,
                    date_range,
                    updated_at=_FIXED_TIMESTAMP,
                )
            ),
        }
        expected_rows = {
            table: _collect(frame)
            for table, frame in expected_frames.items()
        }

        streaming_revenue = _optional_frame(
            spark,
            gold_paths(LIVE_REVENUE_TABLE, gold_root=gold_root).gold,
            LIVE_REVENUE_SCHEMA,
        ).filter(
            range_filter(F.to_date("window_start"), date_range)
        )
        streaming_matchmaking = _optional_frame(
            spark,
            gold_paths(LIVE_MATCHMAKING_TABLE, gold_root=gold_root).gold,
            LIVE_MATCHMAKING_SCHEMA,
        ).filter(
            range_filter(F.to_date("window_start"), date_range)
        )

        expected_reconciliation = build_reconciliation_rows(
            expected_frames[MONETIZATION_DAILY_TABLE],
            aggregate_streaming_revenue_daily(streaming_revenue),
            metric_group="revenue",
            dimension_columns=REVENUE_DIMENSION_COLUMNS,
            metrics=REVENUE_RECONCILIATION_METRICS,
            checked_at=_FIXED_TIMESTAMP,
        ).unionByName(
            build_reconciliation_rows(
                expected_frames[MATCHMAKING_QUALITY_DAILY_TABLE],
                aggregate_streaming_matchmaking_daily(
                    streaming_matchmaking
                ),
                metric_group="matchmaking",
                dimension_columns=MATCHMAKING_DIMENSION_COLUMNS,
                metrics=MATCHMAKING_RECONCILIATION_METRICS,
                checked_at=_FIXED_TIMESTAMP,
            )
        )
        expected_rows[STREAMING_BATCH_RECONCILIATION_TABLE] = _collect(
            expected_reconciliation
        )

        reports: dict[str, Any] = {}
        for table in (
            RETENTION_COHORTS_TABLE,
            MONETIZATION_DAILY_TABLE,
            MATCHMAKING_QUALITY_DAILY_TABLE,
            STREAMING_BATCH_RECONCILIATION_TABLE,
        ):
            report = _table_report(
                spark,
                table,
                expected_rows[table],
                date_range,
                gold_root=gold_root,
            )
            if table == STREAMING_BATCH_RECONCILIATION_TABLE:
                rows = _collect(
                    _optional_frame(
                        spark,
                        batch_gold_paths(
                            table, gold_root=gold_root
                        ).gold,
                        STREAMING_BATCH_RECONCILIATION_SCHEMA,
                    ).filter(range_filter("dt", date_range))
                )
                report["failed_reconciliation"] = sum(
                    1 for row in rows if row.get("passed") is not True
                )
            reports[table] = report

        return {
            "start_date": date_range.start.isoformat(),
            "end_date": date_range.end.isoformat(),
            "tables": reports,
        }
    finally:
        spark.stop()


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    result = run(args)
    print(f"{RESULT_MARKER}{json.dumps(result, sort_keys=True)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
