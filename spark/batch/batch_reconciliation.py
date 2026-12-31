"""Streaming-vs-batch reconciliation for daily batch Gold tables."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, TimestampType

from spark.batch.batch_gold import range_filter, write_batch_range
from spark.batch.batch_gold_model import (
    BATCH_GOLD_COLUMNS,
    DEFAULT_GOLD_ROOT,
    MATCHMAKING_QUALITY_DAILY_SCHEMA,
    MATCHMAKING_QUALITY_DAILY_TABLE,
    MONETIZATION_DAILY_SCHEMA,
    MONETIZATION_DAILY_TABLE,
    STREAMING_BATCH_RECONCILIATION_TABLE,
    DateRange,
    batch_gold_paths,
)
from spark.streaming.gold_model import (
    LIVE_MATCHMAKING_SCHEMA,
    LIVE_MATCHMAKING_TABLE,
    LIVE_REVENUE_SCHEMA,
    LIVE_REVENUE_TABLE,
    gold_paths,
)
from spark.utils.delta import read_delta
from spark.utils.fs import path_exists

REVENUE_RECONCILIATION_METRICS = (
    "purchase_count",
    "refund_count",
    "gross_revenue_cents",
    "refund_amount_cents",
    "net_revenue_cents",
)
MATCHMAKING_RECONCILIATION_METRICS = (
    "queue_joined",
    "queue_time_samples",
)
REVENUE_DIMENSION_COLUMNS = ("region", "platform", "currency")
MATCHMAKING_DIMENSION_COLUMNS = ("region", "game_id", "mode")
DEFAULT_RECONCILIATION_TOLERANCE = 0.0


def aggregate_streaming_revenue_daily(
    streaming_revenue: DataFrame,
) -> DataFrame:
    """Roll streaming 1-minute revenue rows up to UTC day and dimensions."""

    return streaming_revenue.groupBy(
        F.to_date("window_start").alias("dt"),
        "region",
        "platform",
        "currency",
    ).agg(
        *[
            F.coalesce(F.sum(F.col(metric)), F.lit(0))
            .cast(LongType())
            .alias(metric)
            for metric in REVENUE_RECONCILIATION_METRICS
        ]
    )


def aggregate_streaming_matchmaking_daily(
    streaming_matchmaking: DataFrame,
) -> DataFrame:
    """Roll streaming 1-minute matchmaking rows up to UTC day and keys."""

    return streaming_matchmaking.groupBy(
        F.to_date("window_start").alias("dt"),
        "region",
        "game_id",
        "mode",
    ).agg(
        *[
            F.coalesce(F.sum(F.col(metric)), F.lit(0))
            .cast(LongType())
            .alias(metric)
            for metric in MATCHMAKING_RECONCILIATION_METRICS
        ]
    )


def build_reconciliation_rows(
    batch_daily: DataFrame,
    streaming_daily: DataFrame,
    *,
    metric_group: str,
    dimension_columns: tuple[str, ...],
    metrics: tuple[str, ...],
    checked_at: datetime | None = None,
    tolerance: float = DEFAULT_RECONCILIATION_TOLERANCE,
) -> DataFrame:
    """Compare additive batch and streaming metrics by date and dimension key."""

    checked_at = checked_at or datetime.now(UTC)
    keys = ["dt", *dimension_columns]
    batch = batch_daily.select(
        *keys,
        *[
            F.col(metric).cast(DoubleType()).alias(f"_batch_{metric}")
            for metric in metrics
        ],
    )
    streaming = streaming_daily.select(
        *keys,
        *[
            F.col(metric).cast(DoubleType()).alias(f"_stream_{metric}")
            for metric in metrics
        ],
    )
    joined = batch.join(streaming, on=keys, how="full_outer")
    dimension_key = F.concat_ws(
        "|", *[F.col(column) for column in dimension_columns]
    )
    rows: DataFrame | None = None
    for metric in metrics:
        batch_value = F.coalesce(
            F.col(f"_batch_{metric}"), F.lit(0.0)
        ).cast(DoubleType())
        streaming_value = F.coalesce(
            F.col(f"_stream_{metric}"), F.lit(0.0)
        ).cast(DoubleType())
        absolute_delta = (batch_value - streaming_value).cast(DoubleType())
        row = joined.select(
            F.col("dt"),
            F.lit(metric_group).alias("metric_group"),
            dimension_key.alias("dimension_key"),
            F.lit(metric).alias("metric_name"),
            batch_value.alias("batch_value"),
            streaming_value.alias("streaming_value"),
            absolute_delta.alias("absolute_delta"),
            F.lit(float(tolerance)).cast(DoubleType()).alias("tolerance"),
            (F.abs(absolute_delta) <= F.lit(float(tolerance))).alias(
                "passed"
            ),
            F.lit(checked_at).cast(TimestampType()).alias("checked_at"),
        )
        rows = row if rows is None else rows.unionByName(row)
    assert rows is not None
    return rows.select(
        *[
            F.col(column)
            for column in BATCH_GOLD_COLUMNS[
                STREAMING_BATCH_RECONCILIATION_TABLE
            ]
        ]
    )


def _read_optional(
    spark: SparkSession, path: str, schema
) -> DataFrame:
    if not path_exists(spark, path):
        return spark.createDataFrame([], schema)
    return read_delta(spark, path)


def reconcile_date_range(
    spark: SparkSession,
    date_range: DateRange,
    *,
    gold_root: str = DEFAULT_GOLD_ROOT,
    checked_at: datetime | None = None,
    tolerance: float = DEFAULT_RECONCILIATION_TOLERANCE,
) -> dict[str, Any]:
    """Write reconciliation rows for the requested date range."""

    checked_at = checked_at or datetime.now(UTC)
    monetization = _read_optional(
        spark,
        batch_gold_paths(
            MONETIZATION_DAILY_TABLE, gold_root=gold_root
        ).gold,
        MONETIZATION_DAILY_SCHEMA,
    ).filter(range_filter("dt", date_range))
    matchmaking = _read_optional(
        spark,
        batch_gold_paths(
            MATCHMAKING_QUALITY_DAILY_TABLE, gold_root=gold_root
        ).gold,
        MATCHMAKING_QUALITY_DAILY_SCHEMA,
    ).filter(range_filter("dt", date_range))

    streaming_revenue = _read_optional(
        spark,
        gold_paths(LIVE_REVENUE_TABLE, gold_root=gold_root).gold,
        LIVE_REVENUE_SCHEMA,
    ).filter(range_filter(F.to_date("window_start"), date_range))
    streaming_matchmaking = _read_optional(
        spark,
        gold_paths(LIVE_MATCHMAKING_TABLE, gold_root=gold_root).gold,
        LIVE_MATCHMAKING_SCHEMA,
    ).filter(range_filter(F.to_date("window_start"), date_range))

    revenue_rows = build_reconciliation_rows(
        monetization,
        aggregate_streaming_revenue_daily(streaming_revenue),
        metric_group="revenue",
        dimension_columns=REVENUE_DIMENSION_COLUMNS,
        metrics=REVENUE_RECONCILIATION_METRICS,
        checked_at=checked_at,
        tolerance=tolerance,
    )
    matchmaking_rows = build_reconciliation_rows(
        matchmaking,
        aggregate_streaming_matchmaking_daily(streaming_matchmaking),
        metric_group="matchmaking",
        dimension_columns=MATCHMAKING_DIMENSION_COLUMNS,
        metrics=MATCHMAKING_RECONCILIATION_METRICS,
        checked_at=checked_at,
        tolerance=tolerance,
    )
    rows = revenue_rows.unionByName(matchmaking_rows)
    write_batch_range(
        spark,
        rows,
        STREAMING_BATCH_RECONCILIATION_TABLE,
        date_range,
        gold_root=gold_root,
    )

    written = read_delta(
        spark,
        batch_gold_paths(
            STREAMING_BATCH_RECONCILIATION_TABLE, gold_root=gold_root
        ).gold,
    ).filter(range_filter("dt", date_range))
    total = written.count()
    failed = written.filter(~F.col("passed")).count()
    return {
        "start_date": date_range.start.isoformat(),
        "end_date": date_range.end.isoformat(),
        "checked_at": checked_at.isoformat(),
        "tolerance": float(tolerance),
        "rows": total,
        "failed": failed,
        "gold_root": gold_root,
    }


__all__ = [
    "DEFAULT_RECONCILIATION_TOLERANCE",
    "MATCHMAKING_DIMENSION_COLUMNS",
    "MATCHMAKING_RECONCILIATION_METRICS",
    "REVENUE_DIMENSION_COLUMNS",
    "REVENUE_RECONCILIATION_METRICS",
    "aggregate_streaming_matchmaking_daily",
    "aggregate_streaming_revenue_daily",
    "build_reconciliation_rows",
    "reconcile_date_range",
]
