"""Snapshot Postgres dimensions into Bronze and current-state Silver Delta tables."""

from __future__ import annotations

import argparse
import json
import os
import uuid
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType

from spark.dimensions_model import (
    DEFAULT_BRONZE_ROOT,
    DEFAULT_SILVER_ROOT,
    DIMENSION_COLUMNS,
    DIMENSION_RAW_COLUMNS,
    DIMENSION_RAW_DDL,
    DIMENSION_RAW_SCHEMAS,
    DIMENSION_SCHEMAS,
    DIMENSION_SILVER_COLUMNS,
    DIMENSION_SILVER_DDL,
    DIMENSION_SILVER_SCHEMAS,
    DIMENSION_TABLES,
    PRIMARY_KEYS,
    SOURCE_TABLES,
    dimension_paths,
)
from spark.utils.delta import (
    DeltaTableSpec,
    append_idempotent,
    ensure_delta_table,
    transaction_app_id,
)
from spark.utils.session import build_spark_session


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Read dims.* from Postgres over JDBC and write raw Bronze snapshots "
            "plus current-state Silver dimension tables."
        )
    )
    parser.add_argument(
        "--jdbc-url",
        default=None,
        help=(
            "JDBC URL. Defaults to POSTGRES_JDBC_URL or "
            "jdbc:postgresql://postgres:5432/<POSTGRES_DB>."
        ),
    )
    parser.add_argument(
        "--postgres-user",
        default=os.environ.get("POSTGRES_USER", "postgres"),
    )
    parser.add_argument(
        "--postgres-password",
        default=os.environ.get("POSTGRES_PASSWORD", "postgres123"),
    )
    parser.add_argument("--bronze-root", default=DEFAULT_BRONZE_ROOT)
    parser.add_argument("--silver-root", default=DEFAULT_SILVER_ROOT)
    parser.add_argument(
        "--snapshot-id",
        default=None,
        help="Snapshot identifier; defaults to a new UUID hex per run.",
    )
    parser.add_argument(
        "--loaded-at",
        default=None,
        help="ISO-8601 snapshot load timestamp; defaults to current UTC time.",
    )
    return parser.parse_args(argv)


def _jdbc_url(args: argparse.Namespace) -> str:
    if args.jdbc_url:
        return args.jdbc_url
    configured = os.environ.get("POSTGRES_JDBC_URL")
    if configured:
        return configured
    database = os.environ.get("POSTGRES_DB", "game")
    return f"jdbc:postgresql://postgres:5432/{database}"


def _read_table(
    spark: SparkSession,
    table: str,
    *,
    jdbc_url: str,
    user: str,
    password: str,
) -> DataFrame:
    raw = (
        spark.read.format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", SOURCE_TABLES[table])
        .option("user", user)
        .option("password", password)
        .option("driver", "org.postgresql.Driver")
        .load()
    )
    selects = []
    for field in DIMENSION_SCHEMAS[table].fields:
        column = F.col(f"`{field.name}`")
        if isinstance(field.dataType, TimestampType):
            column = column.cast(TimestampType())
        else:
            column = column.cast(field.dataType)
        selects.append(column.alias(field.name))
    return raw.select(*selects)


def _validate_dimensions(frames: Mapping[str, DataFrame]) -> None:
    for table in DIMENSION_TABLES:
        frame = frames[table]
        keys = PRIMARY_KEYS[table]
        null_filter = None
        for key in keys:
            condition = F.col(key).isNull()
            null_filter = condition if null_filter is None else (null_filter | condition)
        if frame.filter(null_filter).limit(1).count():
            raise RuntimeError(f"dims.{table} contains null primary keys")
        duplicate = (
            frame.groupBy(*keys)
            .count()
            .filter(F.col("count") > 1)
            .limit(1)
            .count()
        )
        if duplicate:
            raise RuntimeError(f"dims.{table} contains duplicate primary keys")

    orphan_devices = (
        frames["devices"]
        .select("player_id")
        .distinct()
        .join(
            frames["players"].select("player_id").distinct(),
            on="player_id",
            how="left_anti",
        )
        .limit(1)
        .count()
    )
    if orphan_devices:
        raise RuntimeError("dims.devices references unknown players")


def _ensure_dimension_tables(
    spark: SparkSession, bronze_root: str, silver_root: str
) -> None:
    for table in DIMENSION_TABLES:
        paths = dimension_paths(
            table, bronze_root=bronze_root, silver_root=silver_root
        )
        ensure_delta_table(
            spark,
            DeltaTableSpec(
                paths.raw,
                DIMENSION_RAW_DDL[table],
                DIMENSION_RAW_SCHEMAS[table],
                append_only=True,
            ),
        )
        ensure_delta_table(
            spark,
            DeltaTableSpec(
                paths.current,
                DIMENSION_SILVER_DDL[table],
                DIMENSION_SILVER_SCHEMAS[table],
                append_only=False,
            ),
        )


def _raw_frame(
    frame: DataFrame,
    table: str,
    *,
    snapshot_id: str,
    loaded_at: datetime,
) -> DataFrame:
    return frame.select(
        *[
            F.col(name).alias(name)
            for name in DIMENSION_COLUMNS[table]
        ],
        F.lit(snapshot_id).alias("snapshot_id"),
        F.lit(loaded_at).cast(TimestampType()).alias("loaded_at"),
        F.lit(SOURCE_TABLES[table]).alias("source_table"),
    ).select(*[F.col(name) for name in DIMENSION_RAW_COLUMNS[table]])


def sync_dimensions(
    spark: SparkSession,
    *,
    jdbc_url: str,
    user: str,
    password: str,
    bronze_root: str = DEFAULT_BRONZE_ROOT,
    silver_root: str = DEFAULT_SILVER_ROOT,
    snapshot_id: str | None = None,
    loaded_at: datetime | None = None,
) -> dict[str, Any]:
    """Copy all four Postgres dimension tables into Delta in one pass."""

    snapshot_id = snapshot_id or uuid.uuid4().hex
    loaded_at = loaded_at or datetime.now(UTC)
    if loaded_at.tzinfo is None:
        raise ValueError("loaded_at must be timezone-aware")
    loaded_at = loaded_at.astimezone(UTC)

    _ensure_dimension_tables(spark, bronze_root, silver_root)
    frames = {
        table: _read_table(
            spark,
            table,
            jdbc_url=jdbc_url,
            user=user,
            password=password,
        )
        for table in DIMENSION_TABLES
    }
    _validate_dimensions(frames)

    counts: dict[str, int] = {}
    raw_frames: dict[str, DataFrame] = {}
    for table in DIMENSION_TABLES:
        raw = _raw_frame(
            frames[table],
            table,
            snapshot_id=snapshot_id,
            loaded_at=loaded_at,
        ).cache()
        raw_frames[table] = raw
        counts[table] = raw.count()
        paths = dimension_paths(
            table, bronze_root=bronze_root, silver_root=silver_root
        )
        append_idempotent(
            raw,
            paths.raw,
            app_id=transaction_app_id("dims-raw", snapshot_id, table),
            batch_id=0,
        )

    # Only after every validated raw snapshot is durable do we replace the
    # analyst-facing current snapshot tables.
    for table in DIMENSION_TABLES:
        paths = dimension_paths(
            table, bronze_root=bronze_root, silver_root=silver_root
        )
        current = raw_frames[table].select(
            *[
                F.col(name).alias(name)
                for name in DIMENSION_SILVER_COLUMNS[table]
            ]
        )
        (
            current.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "false")
            .save(paths.current)
        )

    for raw in raw_frames.values():
        raw.unpersist()

    return {
        "snapshot_id": snapshot_id,
        "loaded_at": loaded_at.isoformat(),
        "counts": counts,
        "bronze_root": bronze_root,
        "silver_root": silver_root,
    }


def run(args: argparse.Namespace) -> dict[str, Any]:
    spark = build_spark_session("sync-dimensions")
    try:
        return sync_dimensions(
            spark,
            jdbc_url=_jdbc_url(args),
            user=args.postgres_user,
            password=args.postgres_password,
            bronze_root=args.bronze_root,
            silver_root=args.silver_root,
            snapshot_id=args.snapshot_id,
            loaded_at=(
                datetime.fromisoformat(args.loaded_at.replace("Z", "+00:00"))
                if args.loaded_at
                else None
            ),
        )
    finally:
        spark.stop()


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    summary = run(args)
    print(f"DIM_SYNC_JSON={json.dumps(summary, sort_keys=True)}")
    print(
        "Synced dimensions snapshot "
        f"{summary['snapshot_id']}: "
        + ", ".join(
            f"{name}={count}" for name, count in summary["counts"].items()
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
