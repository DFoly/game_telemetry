"""Hourly Delta compaction, optimization, and safe vacuum."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any

from py4j.protocol import Py4JJavaError
from pyspark.sql import SparkSession

from generators.contracts import SOURCE_TOPICS
from generators.dimension_contract import DIMENSION_TABLES
from spark.batch.batch_gold_model import (
    DEFAULT_BRONZE_ROOT,
    DEFAULT_GOLD_ROOT,
    DEFAULT_SILVER_ROOT,
    MATCHMAKING_QUALITY_DAILY_TABLE,
    MONETIZATION_DAILY_TABLE,
    RETENTION_COHORTS_TABLE,
    STREAMING_BATCH_RECONCILIATION_TABLE,
)
from spark.streaming.gold_model import (
    ANTI_CHEAT_TABLE,
    GOLD_TABLES,
    LIVE_CCU_TABLE,
    LIVE_MATCHMAKING_TABLE,
    LIVE_REVENUE_TABLE,
    SERVER_HEALTH_TABLE,
)
from spark.utils.delta import delta_identifier, read_delta
from spark.utils.fs import path_exists

DEFAULT_VACUUM_RETAIN_HOURS = 168
MIN_VACUUM_RETAIN_HOURS = 168

_SILVER_ZORDER = {
    "session_events": ("ip_region", "platform"),
    "match_events": ("region", "game_id", "mode"),
    "gameplay_events": ("region", "game_id", "mode"),
    "purchases": ("region", "platform", "currency"),
    "reports": ("region", "game_id"),
    "server_metrics": ("server_id", "region"),
}
_GOLD_ZORDER = {
    LIVE_CCU_TABLE: ("region", "platform"),
    LIVE_MATCHMAKING_TABLE: ("region", "game_id", "mode"),
    LIVE_REVENUE_TABLE: ("region", "platform", "currency"),
    SERVER_HEALTH_TABLE: ("server_id", "region"),
    ANTI_CHEAT_TABLE: ("player_id",),
    RETENTION_COHORTS_TABLE: ("region", "platform"),
    MONETIZATION_DAILY_TABLE: ("region", "platform", "currency"),
    MATCHMAKING_QUALITY_DAILY_TABLE: ("region", "game_id", "mode"),
    STREAMING_BATCH_RECONCILIATION_TABLE: (
        "metric_group",
        "dimension_key",
        "metric_name",
    ),
}


@dataclass(frozen=True, slots=True)
class MaintenanceTarget:
    """One Delta table covered by hourly maintenance."""

    key: str
    path: str
    zorder_columns: tuple[str, ...] = ()


def maintenance_targets(
    *,
    bronze_root: str = DEFAULT_BRONZE_ROOT,
    silver_root: str = DEFAULT_SILVER_ROOT,
    gold_root: str = DEFAULT_GOLD_ROOT,
) -> tuple[MaintenanceTarget, ...]:
    """Return the fixed registry of Delta tables managed by maintenance."""

    bronze_root = bronze_root.rstrip("/")
    silver_root = silver_root.rstrip("/")
    gold_root = gold_root.rstrip("/")
    targets: list[MaintenanceTarget] = []

    for topic in SOURCE_TOPICS:
        targets.append(
            MaintenanceTarget(
                key=f"bronze/{topic}",
                path=f"{bronze_root}/{topic}",
            )
        )
        targets.append(
            MaintenanceTarget(
                key=f"bronze/_dlq/{topic}",
                path=f"{bronze_root}/_dlq/{topic}",
            )
        )
    for dimension in DIMENSION_TABLES:
        targets.append(
            MaintenanceTarget(
                key=f"bronze/dim_{dimension}",
                path=f"{bronze_root}/dim_{dimension}",
            )
        )

    for topic in SOURCE_TOPICS:
        targets.append(
            MaintenanceTarget(
                key=f"silver/{topic}",
                path=f"{silver_root}/{topic}",
                zorder_columns=_SILVER_ZORDER.get(topic, ()),
            )
        )
        targets.append(
            MaintenanceTarget(
                key=f"silver/_dlq/{topic}",
                path=f"{silver_root}/_dlq/{topic}",
            )
        )
    for dimension in DIMENSION_TABLES:
        targets.append(
            MaintenanceTarget(
                key=f"silver/dim_{dimension}",
                path=f"{silver_root}/dim_{dimension}",
            )
        )

    for table in GOLD_TABLES:
        targets.append(
            MaintenanceTarget(
                key=f"gold/{table}",
                path=f"{gold_root}/{table}",
                zorder_columns=_GOLD_ZORDER.get(table, ()),
            )
        )
    for table in (
        RETENTION_COHORTS_TABLE,
        MONETIZATION_DAILY_TABLE,
        MATCHMAKING_QUALITY_DAILY_TABLE,
        STREAMING_BATCH_RECONCILIATION_TABLE,
    ):
        targets.append(
            MaintenanceTarget(
                key=f"gold/{table}",
                path=f"{gold_root}/{table}",
                zorder_columns=_GOLD_ZORDER.get(table, ()),
            )
        )

    seen: set[str] = set()
    for target in targets:
        if target.key in seen:
            raise RuntimeError(f"duplicate maintenance target: {target.key}")
        seen.add(target.key)
    return tuple(targets)


def _optimize_sql(target: MaintenanceTarget) -> str:
    identifier = delta_identifier(target.path)
    if not target.zorder_columns:
        return f"OPTIMIZE {identifier}"
    columns = ", ".join(f"`{column}`" for column in target.zorder_columns)
    return f"OPTIMIZE {identifier} ZORDER BY ({columns})"


def _vacuum_sql(target: MaintenanceTarget, retain_hours: int) -> str:
    return (
        f"VACUUM {delta_identifier(target.path)} "
        f"RETAIN {retain_hours} HOURS"
    )


def _path_exists(spark: SparkSession, path: str) -> bool:
    """Treat a missing S3 bucket as a missing path, not a job failure."""

    try:
        return path_exists(spark, path)
    except Py4JJavaError as exc:
        message = str(exc)
        if "UnknownStoreException" in message or "NoSuchBucket" in message:
            return False
        raise


def run_maintenance(
    spark: SparkSession,
    *,
    bronze_root: str = DEFAULT_BRONZE_ROOT,
    silver_root: str = DEFAULT_SILVER_ROOT,
    gold_root: str = DEFAULT_GOLD_ROOT,
    vacuum_retain_hours: int = DEFAULT_VACUUM_RETAIN_HOURS,
    targets: tuple[MaintenanceTarget, ...] | None = None,
) -> dict[str, Any]:
    """Optimize and vacuum every existing registered Delta table."""

    if vacuum_retain_hours < MIN_VACUUM_RETAIN_HOURS:
        raise ValueError(
            "vacuum_retain_hours must be at least "
            f"{MIN_VACUUM_RETAIN_HOURS} hours"
        )
    # Keep delta's parallel file listing/deletion bounded in the local cluster;
    # the default shuffle partition count makes vacuum spawn thousands of
    # no-op tasks on these tiny tables.
    parallel_partitions = max(1, min(4, spark.sparkContext.defaultParallelism))
    partition_str = str(parallel_partitions)
    spark.conf.set("spark.sql.shuffle.partitions", partition_str)
    spark.conf.set(
        "spark.sql.sources.parallelPartitionDiscovery.parallelism",
        partition_str,
    )
    spark.conf.set(
        "spark.databricks.delta.vacuum.parallelDelete.parallelism",
        partition_str,
    )
    selected = targets or maintenance_targets(
        bronze_root=bronze_root,
        silver_root=silver_root,
        gold_root=gold_root,
    )
    results: dict[str, dict[str, Any]] = {}
    optimized = 0
    skipped: list[str] = []
    for target in selected:
        if not _path_exists(spark, target.path):
            results[target.key] = {
                "path": target.path,
                "status": "skipped",
            }
            skipped.append(target.key)
            continue
        if target.zorder_columns:
            actual_columns = set(read_delta(spark, target.path).columns)
            missing = [
                column
                for column in target.zorder_columns
                if column not in actual_columns
            ]
            if missing:
                raise RuntimeError(
                    f"{target.key}: ZORDER columns missing from table: {missing}"
                )
        optimize_started = time.monotonic()
        spark.sql(_optimize_sql(target))
        optimize_seconds = round(time.monotonic() - optimize_started, 3)
        vacuum_started = time.monotonic()
        spark.sql(_vacuum_sql(target, vacuum_retain_hours))
        vacuum_seconds = round(time.monotonic() - vacuum_started, 3)
        results[target.key] = {
            "path": target.path,
            "status": "optimized",
            "zorder_columns": list(target.zorder_columns),
            "optimize_seconds": optimize_seconds,
            "vacuum_seconds": vacuum_seconds,
        }
        optimized += 1
    return {
        "vacuum_retain_hours": vacuum_retain_hours,
        "optimized": optimized,
        "skipped": skipped,
        "tables": results,
    }


__all__ = [
    "DEFAULT_VACUUM_RETAIN_HOURS",
    "MIN_VACUUM_RETAIN_HOURS",
    "MaintenanceTarget",
    "maintenance_targets",
    "run_maintenance",
]
