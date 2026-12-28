"""Spark-side checks for dimension snapshots and Silver enrichment joins."""

from __future__ import annotations

import argparse
import json
from collections.abc import Mapping, Sequence
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark.dimensions_model import (
    DEFAULT_BRONZE_ROOT,
    DEFAULT_SILVER_ROOT,
    DIMENSION_RAW_COLUMNS,
    DIMENSION_RAW_SCHEMAS,
    DIMENSION_SILVER_COLUMNS,
    DIMENSION_SILVER_SCHEMAS,
    DIMENSION_TABLES,
    PRIMARY_KEYS,
    composite_key_checksum,
    dimension_paths,
    keys_checksum,
)
from spark.utils.session import build_spark_session

RESULT_MARKER = "DIM_RECONCILIATION_JSON="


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


def _path_exists(spark: SparkSession, path: str) -> bool:
    jvm = spark._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    filesystem = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())
    return bool(filesystem.exists(hadoop_path))


def _key_checksum(rows: Sequence[tuple[str, ...]]) -> str:
    if not rows:
        return keys_checksum([])
    if len(rows[0]) == 1:
        return keys_checksum(row[0] for row in rows)
    return composite_key_checksum(rows)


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
        raw = spark.read.format("delta").load(paths.raw).cache()
        current = (
            current_frames[table]
            if current_frames is not None
            else spark.read.format("delta").load(paths.current).cache()
        )

        snapshot_counts = {
            str(row["snapshot_id"]): int(row["count"])
            for row in raw.groupBy("snapshot_id").count().collect()
        }
        raw_count = sum(snapshot_counts.values())
        snapshot_rows = raw
        if snapshot_id is not None:
            if snapshot_counts.get(snapshot_id, 0) == 0:
                raise RuntimeError(
                    f"raw dimension table {paths.raw} has no snapshot {snapshot_id}"
                )
            snapshot_rows = raw.filter(F.col("snapshot_id") == snapshot_id)
            snapshot_count = snapshot_counts[snapshot_id]
        else:
            snapshot_count = raw_count
        distinct_raw_keys = snapshot_rows.select(*PRIMARY_KEYS[table]).distinct().count()

        current_key_rows = current.select(*PRIMARY_KEYS[table]).collect()
        current_rows = [
            tuple(str(value) for value in row) for row in current_key_rows
        ]
        null_keys = sum(
            1 for row in current_key_rows if any(value is None for value in row)
        )
        distinct_current_keys = len(set(current_rows))
        duplicate_keys = len(current_rows) - distinct_current_keys

        expected_schema = DIMENSION_SILVER_SCHEMAS[table]
        actual_schema = current.schema
        schema_ok = [
            (field.name, field.dataType.simpleString())
            for field in actual_schema.fields
        ] == [
            (field.name, field.dataType.simpleString())
            for field in expected_schema.fields
        ] and tuple(DIMENSION_SILVER_COLUMNS[table]) == tuple(
            field.name for field in actual_schema.fields
        )
        raw_schema_ok = [
            (field.name, field.dataType.simpleString())
            for field in raw.schema.fields
        ] == [
            (field.name, field.dataType.simpleString())
            for field in DIMENSION_RAW_SCHEMAS[table].fields
        ] and tuple(DIMENSION_RAW_COLUMNS[table]) == tuple(
            field.name for field in raw.schema.fields
        )

        report[table] = {
            "raw_count": raw_count,
            "raw_snapshot_count": snapshot_count,
            "raw_snapshot_distinct_keys": distinct_raw_keys,
            "raw_schema_ok": raw_schema_ok,
            "silver_count": len(current_rows),
            "silver_distinct_keys": distinct_current_keys,
            "silver_key_checksum": _key_checksum(current_rows),
            "silver_null_keys": null_keys,
            "silver_duplicate_keys": duplicate_keys,
            "silver_schema_ok": schema_ok,
            "silver_columns": [field.name for field in actual_schema.fields],
        }
        raw.unpersist()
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
    right_columns = [f"__right_key_{index}" for index in range(len(dimension_keys))]
    left = events.select(
        *[
            F.col(name).alias(alias)
            for name, alias in zip(event_keys, left_columns, strict=True)
        ]
    ).distinct()
    right = dimension.select(
        *[
            F.col(name).alias(alias)
            for name, alias in zip(dimension_keys, right_columns, strict=True)
        ]
    ).distinct()
    condition = None
    for left_column, right_column in zip(left_columns, right_columns, strict=True):
        part = F.col(left_column) == F.col(right_column)
        condition = part if condition is None else (condition & part)
    return left.join(right, condition, how="left_anti").limit(1).count()


def _enrichment_checks(
    spark: SparkSession,
    *,
    silver_root: str,
    dimensions: Mapping[str, DataFrame],
) -> dict[str, Any]:
    results: dict[str, Any] = {}
    players = dimensions["players"]
    servers = dimensions["servers"]
    game_modes = dimensions["game_modes"]
    devices = dimensions["devices"]

    def present(table: str) -> DataFrame | None:
        path = f"{silver_root.rstrip('/')}/{table}"
        if not _path_exists(spark, path):
            return None
        # Cache each event fixture: the enrichment checks count and then join
        # the same table several times.
        return spark.read.format("delta").load(path).cache()

    session = present("session_events")
    if session is not None:
        rows = session.count()
        enriched = (
            session.join(
                players.select(
                    "player_id",
                    F.col("region").alias("dim_region"),
                    F.col("plan").alias("dim_plan"),
                ),
                on="player_id",
                how="left",
            )
            .join(
                devices.select(
                    "device_id",
                    F.col("operating_system").alias("device_operating_system"),
                    F.col("client_version").alias("device_client_version"),
                ),
                on="device_id",
                how="left",
            )
        ).cache()
        results["session_events"] = {
            "present": True,
            "rows": rows,
            "enriched_rows": enriched.count(),
            "unmatched_player_ids": _unmatched_keys(
                session, ("player_id",), players, ("player_id",)
            ),
            "unmatched_device_ids": _unmatched_keys(
                session, ("device_id",), devices, ("device_id",)
            ),
            "sample": [
                row.asDict()
                for row in enriched.select(
                    "event_id",
                    "player_id",
                    "dim_region",
                    "dim_plan",
                    "device_operating_system",
                    "device_client_version",
                )
                .limit(1)
                .collect()
            ],
        }

    matches = present("match_events")
    if matches is not None:
        rows = matches.count()
        enriched = (
            matches.join(
                players.select(
                    "player_id",
                    F.col("region").alias("dim_region"),
                    F.col("plan").alias("dim_plan"),
                ),
                on="player_id",
                how="left",
            )
            .join(
                servers.select(
                    F.col("server_id"),
                    F.col("region").alias("server_region"),
                    F.col("capacity").alias("server_capacity"),
                ),
                on="server_id",
                how="left",
            )
            .join(
                game_modes.select(
                    "game_id",
                    "mode",
                    F.col("max_team_size").alias("dim_max_team_size"),
                    F.col("ranked").alias("dim_ranked"),
                ),
                on=["game_id", "mode"],
                how="left",
            )
        ).cache()
        results["match_events"] = {
            "present": True,
            "rows": rows,
            "enriched_rows": enriched.count(),
            "unmatched_player_ids": _unmatched_keys(
                matches, ("player_id",), players, ("player_id",)
            ),
            "unmatched_game_modes": _unmatched_keys(
                matches,
                ("game_id", "mode"),
                game_modes,
                ("game_id", "mode"),
            ),
            "unmatched_server_ids": _unmatched_keys(
                matches.filter(F.col("server_id").isNotNull()),
                ("server_id",),
                servers,
                ("server_id",),
            ),
            "sample": [
                row.asDict()
                for row in enriched.select(
                    "event_id",
                    "player_id",
                    "dim_region",
                    "dim_plan",
                    "server_region",
                    "server_capacity",
                    "dim_max_team_size",
                )
                .limit(1)
                .collect()
            ],
        }

    gameplay = present("gameplay_events")
    if gameplay is not None:
        rows = gameplay.count()
        enriched = gameplay.join(
            players.select(
                "player_id",
                F.col("region").alias("dim_region"),
                F.col("plan").alias("dim_plan"),
            ),
            on="player_id",
            how="left",
        ).cache()
        results["gameplay_events"] = {
            "present": True,
            "rows": rows,
            "enriched_rows": enriched.count(),
            "unmatched_player_ids": _unmatched_keys(
                gameplay, ("player_id",), players, ("player_id",)
            ),
        }

    purchases = present("purchases")
    if purchases is not None:
        rows = purchases.count()
        enriched = purchases.join(
            players.select(
                "player_id",
                F.col("region").alias("dim_region"),
                F.col("plan").alias("dim_plan"),
            ),
            on="player_id",
            how="left",
        ).cache()
        results["purchases"] = {
            "present": True,
            "rows": rows,
            "enriched_rows": enriched.count(),
            "unmatched_player_ids": _unmatched_keys(
                purchases, ("player_id",), players, ("player_id",)
            ),
            "sample": [
                row.asDict()
                for row in enriched.select(
                    "event_id", "player_id", "dim_region", "dim_plan"
                )
                .limit(1)
                .collect()
            ],
        }

    reports = present("reports")
    if reports is not None:
        rows = reports.count()
        enriched = reports.join(
            players.select(
                F.col("player_id").alias("reporter_id"),
                F.col("region").alias("dim_region"),
                F.col("plan").alias("dim_plan"),
            ),
            on="reporter_id",
            how="left",
        ).cache()
        results["reports"] = {
            "present": True,
            "rows": rows,
            "enriched_rows": enriched.count(),
            "unmatched_reporter_ids": _unmatched_keys(
                reports, ("reporter_id",), players, ("player_id",)
            ),
        }

    metrics = present("server_metrics")
    if metrics is not None:
        rows = metrics.count()
        enriched = metrics.join(
            servers.select(
                F.col("server_id"),
                F.col("region").alias("dim_region"),
                F.col("capacity").alias("dim_capacity"),
            ),
            on="server_id",
            how="left",
        ).cache()
        results["server_metrics"] = {
            "present": True,
            "rows": rows,
            "enriched_rows": enriched.count(),
            "unmatched_server_ids": _unmatched_keys(
                metrics, ("server_id",), servers, ("server_id",)
            ),
            "sample": [
                row.asDict()
                for row in enriched.select(
                    "event_id", "server_id", "dim_region", "dim_capacity"
                )
                .limit(1)
                .collect()
            ],
        }

    return results


def run(args: argparse.Namespace) -> dict[str, Any]:
    spark = build_spark_session("reconcile-dimensions")
    try:
        dimensions = {
            table: spark.read.format("delta").load(
                dimension_paths(
                    table,
                    bronze_root=args.bronze_root,
                    silver_root=args.silver_root,
                ).current
            ).cache()
            for table in DIMENSION_TABLES
        }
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
        spark.stop()


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    result = run(args)
    print(f"{RESULT_MARKER}{json.dumps(result, sort_keys=True)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
