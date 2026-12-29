"""Spark-side checks for dimension snapshots and Silver enrichment joins."""

from __future__ import annotations

import argparse
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark.dimensions_model import (
    DEFAULT_BRONZE_ROOT,
    DEFAULT_SILVER_ROOT,
    DIMENSION_RAW_SCHEMAS,
    DIMENSION_SILVER_SCHEMAS,
    DIMENSION_TABLES,
    PRIMARY_KEYS,
    composite_key_checksum,
    dimension_paths,
)
from spark.utils.delta import read_delta
from spark.utils.fs import path_exists
from spark.utils.schema import schema_matches
from spark.utils.session import build_spark_session

RESULT_MARKER = "DIM_RECONCILIATION_JSON="

_PLAYER_JOIN_COLUMNS = (
    ("player_id", "player_id"),
    ("region", "dim_region"),
    ("plan", "dim_plan"),
)


@dataclass(frozen=True, slots=True)
class DimensionJoin:
    """One left join from an event table to a dimension frame."""

    dimension: str
    join_on: tuple[str, ...]
    columns: tuple[tuple[str, str], ...]


@dataclass(frozen=True, slots=True)
class UnmatchedCheck:
    """One unmatched-key count reported for an enriched event table."""

    report_field: str
    dimension: str
    event_keys: tuple[str, ...]
    dimension_keys: tuple[str, ...]
    ignore_null: bool = False


@dataclass(frozen=True, slots=True)
class EnrichmentSpec:
    """Joins, unmatched checks and sample columns for one Silver event table."""

    table: str
    joins: tuple[DimensionJoin, ...]
    unmatched: tuple[UnmatchedCheck, ...]
    sample_columns: tuple[str, ...] = ()


_PLAYER_JOIN = DimensionJoin(
    "players", ("player_id",), _PLAYER_JOIN_COLUMNS
)
_PLAYER_UNMATCHED = UnmatchedCheck(
    "unmatched_player_ids",
    "players",
    ("player_id",),
    ("player_id",),
)
_SERVER_UNMATCHED = UnmatchedCheck(
    "unmatched_server_ids",
    "servers",
    ("server_id",),
    ("server_id",),
    ignore_null=True,
)

ENRICHMENT_SPECS: tuple[EnrichmentSpec, ...] = (
    EnrichmentSpec(
        table="session_events",
        joins=(
            _PLAYER_JOIN,
            DimensionJoin(
                "devices",
                ("device_id",),
                (
                    ("device_id", "device_id"),
                    ("operating_system", "device_operating_system"),
                    ("client_version", "device_client_version"),
                ),
            ),
        ),
        unmatched=(
            _PLAYER_UNMATCHED,
            UnmatchedCheck(
                "unmatched_device_ids",
                "devices",
                ("device_id",),
                ("device_id",),
            ),
        ),
        sample_columns=(
            "event_id",
            "player_id",
            "dim_region",
            "dim_plan",
            "device_operating_system",
            "device_client_version",
        ),
    ),
    EnrichmentSpec(
        table="match_events",
        joins=(
            _PLAYER_JOIN,
            DimensionJoin(
                "servers",
                ("server_id",),
                (
                    ("server_id", "server_id"),
                    ("region", "server_region"),
                    ("capacity", "server_capacity"),
                ),
            ),
            DimensionJoin(
                "game_modes",
                ("game_id", "mode"),
                (
                    ("game_id", "game_id"),
                    ("mode", "mode"),
                    ("max_team_size", "dim_max_team_size"),
                    ("ranked", "dim_ranked"),
                ),
            ),
        ),
        unmatched=(
            _PLAYER_UNMATCHED,
            UnmatchedCheck(
                "unmatched_game_modes",
                "game_modes",
                ("game_id", "mode"),
                ("game_id", "mode"),
            ),
            _SERVER_UNMATCHED,
        ),
        sample_columns=(
            "event_id",
            "player_id",
            "dim_region",
            "dim_plan",
            "server_region",
            "server_capacity",
            "dim_max_team_size",
        ),
    ),
    EnrichmentSpec(
        table="gameplay_events",
        joins=(_PLAYER_JOIN,),
        unmatched=(_PLAYER_UNMATCHED,),
    ),
    EnrichmentSpec(
        table="purchases",
        joins=(_PLAYER_JOIN,),
        unmatched=(_PLAYER_UNMATCHED,),
        sample_columns=("event_id", "player_id", "dim_region", "dim_plan"),
    ),
    EnrichmentSpec(
        table="reports",
        joins=(
            DimensionJoin(
                "players",
                ("reporter_id",),
                (
                    ("player_id", "reporter_id"),
                    ("region", "dim_region"),
                    ("plan", "dim_plan"),
                ),
            ),
        ),
        unmatched=(
            UnmatchedCheck(
                "unmatched_reporter_ids",
                "players",
                ("reporter_id",),
                ("player_id",),
            ),
        ),
    ),
    EnrichmentSpec(
        table="server_metrics",
        joins=(
            DimensionJoin(
                "servers",
                ("server_id",),
                (
                    ("server_id", "server_id"),
                    ("region", "dim_region"),
                    ("capacity", "dim_capacity"),
                ),
            ),
        ),
        unmatched=(
            UnmatchedCheck(
                "unmatched_server_ids",
                "servers",
                ("server_id",),
                ("server_id",),
            ),
        ),
        sample_columns=("event_id", "server_id", "dim_region", "dim_capacity"),
    ),
)


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Reconcile dimension Delta snapshots and Silver enrichment joins."
    )
    parser.add_argument("--bronze-root", default=DEFAULT_BRONZE_ROOT)
    parser.add_argument("--silver-root", default=DEFAULT_SILVER_ROOT)
    parser.add_argument(
        "--snapshot-id",
        default=None,
        help="Snapshot id expected to be the latest raw dimension snapshot.",
    )
    return parser.parse_args(argv)


def _dimension_report(
    spark: SparkSession,
    *,
    bronze_root: str,
    silver_root: str,
    snapshot_id: str | None,
    current_frames: Mapping[str, DataFrame] | None = None,
) -> dict[str, Any]:
    report: dict[str, Any] = {}
    for table in DIMENSION_TABLES:
        paths = dimension_paths(
            table, bronze_root=bronze_root, silver_root=silver_root
        )
        raw = read_delta(spark, paths.raw).cache()
        owns_current = current_frames is None
        current = (
            read_delta(spark, paths.current).cache()
            if owns_current
            else current_frames[table]
        )
        try:
            snapshot_counts = {
                str(row["snapshot_id"]): int(row["count"])
                for row in raw.groupBy("snapshot_id").count().collect()
            }
            raw_count = sum(snapshot_counts.values())
            snapshot_rows = raw
            if snapshot_id is not None:
                if snapshot_counts.get(snapshot_id, 0) == 0:
                    raise RuntimeError(
                        f"raw dimension table {paths.raw} has no snapshot "
                        f"{snapshot_id}"
                    )
                snapshot_rows = raw.filter(
                    F.col("snapshot_id") == snapshot_id
                )
                snapshot_count = snapshot_counts[snapshot_id]
            else:
                snapshot_count = raw_count
            distinct_raw_keys = (
                snapshot_rows.select(*PRIMARY_KEYS[table]).distinct().count()
            )

            current_key_rows = current.select(*PRIMARY_KEYS[table]).collect()
            current_rows = [
                tuple(str(value) for value in row)
                for row in current_key_rows
            ]
            null_keys = sum(
                1
                for row in current_key_rows
                if any(value is None for value in row)
            )
            distinct_current_keys = len(set(current_rows))
            duplicate_keys = len(current_rows) - distinct_current_keys

            actual_schema = current.schema
            schema_ok = schema_matches(
                actual_schema, DIMENSION_SILVER_SCHEMAS[table]
            )
            raw_schema_ok = schema_matches(
                raw.schema, DIMENSION_RAW_SCHEMAS[table]
            )

            report[table] = {
                "raw_count": raw_count,
                "raw_snapshot_count": snapshot_count,
                "raw_snapshot_distinct_keys": distinct_raw_keys,
                "raw_schema_ok": raw_schema_ok,
                "silver_count": len(current_rows),
                "silver_distinct_keys": distinct_current_keys,
                "silver_key_checksum": composite_key_checksum(current_rows),
                "silver_null_keys": null_keys,
                "silver_duplicate_keys": duplicate_keys,
                "silver_schema_ok": schema_ok,
                "silver_columns": [
                    field.name for field in actual_schema.fields
                ],
            }
        finally:
            raw.unpersist()
            if owns_current:
                current.unpersist()
    return report


def _unmatched_keys(
    events: DataFrame,
    event_keys: Sequence[str],
    dimension: DataFrame,
    dimension_keys: Sequence[str],
) -> int:
    if len(event_keys) != len(dimension_keys):
        raise ValueError("event and dimension key counts differ")
    # Alias key columns on both sides so same-named join keys cannot resolve
    # ambiguously or collapse to a trivially true self-comparison.
    left_columns = [f"__left_key_{index}" for index in range(len(event_keys))]
    right_columns = [
        f"__right_key_{index}" for index in range(len(dimension_keys))
    ]
    left = events.select(
        *[
            F.col(name).alias(alias)
            for name, alias in zip(event_keys, left_columns, strict=True)
        ]
    ).distinct()
    right = dimension.select(
        *[
            F.col(name).alias(alias)
            for name, alias in zip(
                dimension_keys, right_columns, strict=True
            )
        ]
    ).distinct()
    condition = None
    for left_column, right_column in zip(
        left_columns, right_columns, strict=True
    ):
        part = F.col(left_column) == F.col(right_column)
        condition = part if condition is None else (condition & part)
    return left.join(right, condition, how="left_anti").limit(1).count()


def _apply_joins(
    events: DataFrame,
    joins: Sequence[DimensionJoin],
    dimensions: Mapping[str, DataFrame],
) -> DataFrame:
    enriched = events
    for join in joins:
        dimension = dimensions[join.dimension].select(
            *[
                F.col(source).alias(alias)
                for source, alias in join.columns
            ]
        )
        enriched = enriched.join(
            dimension, on=list(join.join_on), how="left"
        )
    return enriched


def _unmatched_count(
    events: DataFrame,
    check: UnmatchedCheck,
    dimensions: Mapping[str, DataFrame],
) -> int:
    filtered = events
    if check.ignore_null:
        for key in check.event_keys:
            filtered = filtered.filter(F.col(key).isNotNull())
    return _unmatched_keys(
        filtered,
        check.event_keys,
        dimensions[check.dimension],
        check.dimension_keys,
    )


def _enrichment_checks(
    spark: SparkSession,
    *,
    silver_root: str,
    dimensions: Mapping[str, DataFrame],
) -> dict[str, Any]:
    results: dict[str, Any] = {}
    for spec in ENRICHMENT_SPECS:
        path = f"{silver_root.rstrip('/')}/{spec.table}"
        if not path_exists(spark, path):
            continue
        events = read_delta(spark, path).cache()
        enriched: DataFrame | None = None
        try:
            rows = events.count()
            enriched = _apply_joins(events, spec.joins, dimensions).cache()
            report: dict[str, Any] = {
                "present": True,
                "rows": rows,
                "enriched_rows": enriched.count(),
            }
            for check in spec.unmatched:
                report[check.report_field] = _unmatched_count(
                    events, check, dimensions
                )
            if spec.sample_columns:
                report["sample"] = [
                    row.asDict()
                    for row in enriched.select(*spec.sample_columns)
                    .limit(1)
                    .collect()
                ]
            results[spec.table] = report
        finally:
            if enriched is not None:
                enriched.unpersist()
            events.unpersist()
    return results


def run(args: argparse.Namespace) -> dict[str, Any]:
    spark = build_spark_session("reconcile-dimensions")
    try:
        dimensions = {
            table: read_delta(
                spark,
                dimension_paths(
                    table,
                    bronze_root=args.bronze_root,
                    silver_root=args.silver_root,
                ).current,
            ).cache()
            for table in DIMENSION_TABLES
        }
        try:
            return {
                "dimensions": _dimension_report(
                    spark,
                    bronze_root=args.bronze_root,
                    silver_root=args.silver_root,
                    snapshot_id=args.snapshot_id,
                    current_frames=dimensions,
                ),
                "enrichment": _enrichment_checks(
                    spark,
                    silver_root=args.silver_root,
                    dimensions=dimensions,
                ),
            }
        finally:
            for frame in dimensions.values():
                frame.unpersist()
    finally:
        spark.stop()


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    result = run(args)
    print(f"{RESULT_MARKER}{json.dumps(result, sort_keys=True)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
