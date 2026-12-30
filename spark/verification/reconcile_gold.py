"""Spark-side reconstruction and reconciliation for Gold Delta tables."""

from __future__ import annotations

import argparse
import json
from collections.abc import Sequence
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from generators.contracts import (
    GAMEPLAY_TOPIC,
    MATCH_TOPIC,
    PURCHASES_TOPIC,
    REPORTS_TOPIC,
    SERVER_METRICS_TOPIC,
    SESSION_TOPIC,
)
from spark.gold_metrics import (
    aggregate_anti_cheat_features,
    aggregate_live_ccu,
    aggregate_live_matchmaking,
    aggregate_live_revenue,
    aggregate_server_health,
    enrich_anti_cheat_flags,
    enrich_live_matchmaking,
    enrich_server_health,
    normalize_anti_cheat_events,
)
from spark.gold_reconciliation import (
    compare_table_rows,
    gold_key_checksum,
    gold_row_checksum,
    latest_anti_cheat_rows,
    row_key,
)
from spark.streaming.gold_model import (
    ANTI_CHEAT_TABLE,
    AntiCheatThresholds,
    DEFAULT_FEATURE_WINDOW,
    DEFAULT_GOLD_ROOT,
    DEFAULT_SILVER_ROOT,
    DEFAULT_SNAPSHOT_INTERVAL_SECONDS,
    DEFAULT_WINDOW_DURATION,
    FORBIDDEN_TRUTH_COLUMNS,
    GOLD_COLUMNS,
    GOLD_PRIMARY_KEYS,
    GOLD_SCHEMAS,
    GOLD_TABLES,
    LIVE_CCU_TABLE,
    LIVE_MATCHMAKING_TABLE,
    LIVE_REVENUE_TABLE,
    SERVER_HEALTH_TABLE,
    gold_paths,
)
from spark.streaming.silver_model import silver_paths
from spark.utils.delta import read_delta
from spark.utils.fs import path_exists
from spark.utils.schema import schema_matches
from spark.utils.session import build_spark_session

RESULT_MARKER = "GOLD_RECONCILIATION_JSON="


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    defaults = AntiCheatThresholds()
    parser = argparse.ArgumentParser(
        description=(
            "Recompute expected Gold aggregates from Silver and compare them "
            "with the Delta Gold tables."
        )
    )
    parser.add_argument("--gold-root", default=DEFAULT_GOLD_ROOT)
    parser.add_argument("--silver-root", default=DEFAULT_SILVER_ROOT)
    parser.add_argument("--window-duration", default=DEFAULT_WINDOW_DURATION)
    parser.add_argument("--feature-window", default=DEFAULT_FEATURE_WINDOW)
    parser.add_argument(
        "--snapshot-interval-seconds",
        type=float,
        default=DEFAULT_SNAPSHOT_INTERVAL_SECONDS,
    )
    parser.add_argument(
        "--min-damage-events",
        type=int,
        default=defaults.min_damage_events,
    )
    parser.add_argument(
        "--aim-accuracy-threshold",
        type=float,
        default=defaults.aim_accuracy,
    )
    parser.add_argument(
        "--aim-headshot-rate-threshold",
        type=float,
        default=defaults.aim_headshot_rate,
    )
    parser.add_argument(
        "--reaction-time-threshold-ms",
        type=float,
        default=defaults.reaction_time_ms,
    )
    parser.add_argument(
        "--info-pre-aim-ratio-threshold",
        type=float,
        default=defaults.info_pre_aim_ratio,
    )
    parser.add_argument(
        "--min-reports", type=int, default=defaults.min_reports
    )
    args = parser.parse_args(argv)
    args.thresholds = AntiCheatThresholds(
        min_damage_events=args.min_damage_events,
        aim_accuracy=args.aim_accuracy_threshold,
        aim_headshot_rate=args.aim_headshot_rate_threshold,
        reaction_time_ms=args.reaction_time_threshold_ms,
        info_pre_aim_ratio=args.info_pre_aim_ratio_threshold,
        min_reports=args.min_reports,
    )
    return args


def _read_optional_dimension(
    spark: SparkSession, silver_root: str, table: str
) -> DataFrame | None:
    path = f"{silver_root.rstrip('/')}/dim_{table}"
    if not path_exists(spark, path):
        return None
    return read_delta(spark, path)


def _collect_rows(frame: DataFrame) -> list[dict[str, Any]]:
    return [row.asDict(recursive=True) for row in frame.collect()]


def _expected_rows(
    spark: SparkSession, args: argparse.Namespace
) -> dict[str, list[dict[str, Any]]]:
    silver_root = args.silver_root

    def silver(topic: str) -> DataFrame:
        return read_delta(
            spark, silver_paths(topic, silver_root=silver_root).silver
        )

    session_events = silver(SESSION_TOPIC)
    match_events = silver(MATCH_TOPIC)
    server_metrics = silver(SERVER_METRICS_TOPIC)
    gameplay_events = silver(GAMEPLAY_TOPIC)
    reports = silver(REPORTS_TOPIC)
    purchases = silver(PURCHASES_TOPIC)

    matchmaking = enrich_live_matchmaking(
        aggregate_live_matchmaking(
            match_events, window_duration=args.window_duration
        ),
        _read_optional_dimension(spark, silver_root, "game_modes"),
    )
    server_health = enrich_server_health(
        aggregate_server_health(
            server_metrics,
            window_duration=args.window_duration,
            snapshot_interval_seconds=args.snapshot_interval_seconds,
        ),
        _read_optional_dimension(spark, silver_root, "servers"),
    )
    anti_cheat = enrich_anti_cheat_flags(
        aggregate_anti_cheat_features(
            normalize_anti_cheat_events(gameplay_events, reports),
            feature_window=args.feature_window,
            thresholds=args.thresholds,
        ),
        _read_optional_dimension(spark, silver_root, "players"),
    )
    return {
        LIVE_CCU_TABLE: _collect_rows(
            aggregate_live_ccu(
                session_events, window_duration=args.window_duration
            )
        ),
        LIVE_MATCHMAKING_TABLE: _collect_rows(matchmaking),
        SERVER_HEALTH_TABLE: _collect_rows(server_health),
        ANTI_CHEAT_TABLE: _collect_rows(anti_cheat),
        LIVE_REVENUE_TABLE: _collect_rows(
            aggregate_live_revenue(
                purchases, window_duration=args.window_duration
            )
        ),
    }


def _table_report(
    table: str,
    *,
    actual_frame: DataFrame,
    expected_rows: Sequence[dict[str, Any]],
) -> dict[str, Any]:
    actual_rows = _collect_rows(actual_frame)
    keys = [row_key(table, row) for row in actual_rows]
    expected_metric_columns = tuple(
        column for column in GOLD_COLUMNS[table] if column != "updated_at"
    )
    comparison = compare_table_rows(
        table, expected_rows, actual_rows
    )
    schema_ok = schema_matches(actual_frame.schema, GOLD_SCHEMAS[table])
    report: dict[str, Any] = {
        "schema_ok": schema_ok,
        "columns": list(actual_frame.columns),
        "forbidden_columns": [
            column
            for column in actual_frame.columns
            if column in FORBIDDEN_TRUTH_COLUMNS
        ],
        "count": len(actual_rows),
        "distinct_keys": len(set(keys)),
        "null_keys": sum(
            1
            for row in actual_rows
            if any(
                row[key] is None
                for key in GOLD_PRIMARY_KEYS[table]
            )
        ),
        "duplicate_keys": len(keys) - len(set(keys)),
        "key_checksum": gold_key_checksum(table, actual_rows),
        "row_checksum": gold_row_checksum(table, actual_rows),
        "updated_at_null": sum(
            1
            for row in actual_rows
            if row.get("updated_at") is None
        ),
        "expected_count": len(expected_rows),
        "expected_key_checksum": gold_key_checksum(table, expected_rows),
        "expected_columns_ok": tuple(actual_frame.columns)
        == expected_metric_columns + ("updated_at",),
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
    if table == ANTI_CHEAT_TABLE:
        report["flagged_count"] = sum(
            1 for row in actual_rows if row.get("flagged") is True
        )
        report["latest_rows"] = latest_anti_cheat_rows(actual_rows)
    return report


def run(args: argparse.Namespace) -> dict[str, Any]:
    spark = build_spark_session("gold-reconciliation")
    try:
        expected = _expected_rows(spark, args)
        tables: dict[str, Any] = {}
        for table in GOLD_TABLES:
            path = gold_paths(
                table, gold_root=args.gold_root
            ).gold
            actual_frame = read_delta(spark, path)
            tables[table] = _table_report(
                table,
                actual_frame=actual_frame,
                expected_rows=expected[table],
            )
        return {"tables": tables}
    finally:
        spark.stop()


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    result = run(args)
    print(f"{RESULT_MARKER}{json.dumps(result, sort_keys=True)}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
