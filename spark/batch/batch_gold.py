"""Daily batch Gold rebuilds from Silver Delta tables."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, date, datetime
from typing import Any

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType, TimestampType

from generators.contracts import (
    MATCH_TOPIC,
    PURCHASES_TOPIC,
    SESSION_TOPIC,
)
from spark.batch.batch_gold_model import (
    BATCH_GOLD_COLUMNS,
    BATCH_GOLD_SCHEMAS,
    BATCH_PARTITION_COLUMN,
    DEFAULT_GOLD_ROOT,
    DEFAULT_SILVER_ROOT,
    MATCHMAKING_QUALITY_DAILY_TABLE,
    MONETIZATION_DAILY_TABLE,
    RETENTION_COHORTS_TABLE,
    DateRange,
    batch_gold_paths,
)
from spark.streaming.silver_model import silver_paths
from spark.utils.delta import DeltaTableSpec, ensure_delta_table, read_delta
from spark.utils.fs import path_exists

_RETENTION_HORIZONS = (1, 7, 30)


def range_filter(column: str | Column, date_range: DateRange):
    value = F.col(column) if isinstance(column, str) else column
    return value.between(F.lit(date_range.start), F.lit(date_range.end))


def _updated_at_column(updated_at: datetime):
    if updated_at.tzinfo is None:
        raise ValueError("updated_at must be timezone-aware")
    return F.lit(updated_at.astimezone(UTC)).cast(TimestampType())


def _ratio(numerator: str, denominator: str):
    denominator_col = F.col(denominator)
    return (
        F.when(
            denominator_col > 0,
            F.col(numerator).cast(DoubleType())
            / denominator_col.cast(DoubleType()),
        )
        .otherwise(F.lit(None).cast(DoubleType()))
    )


def _latest_session_date(session_events: DataFrame) -> date | None:
    row = session_events.agg(
        F.max(F.to_date("event_time")).alias("max_dt")
    ).first()
    if row is None:
        return None
    return row["max_dt"]


def compute_retention_cohorts(
    session_events: DataFrame,
    date_range: DateRange,
    *,
    updated_at: datetime | None = None,
    latest_event_date: date | None = None,
) -> DataFrame:
    """Rebuild D1/D7/D30 retention cohorts for first-login dates in range."""

    updated_at = updated_at or datetime.now(UTC)
    if latest_event_date is None:
        latest_event_date = _latest_session_date(session_events)

    logins = session_events.filter(F.col("event_type") == "login")
    login_window = Window.partitionBy("player_id").orderBy(
        F.col("event_time").asc(), F.col("event_id").asc()
    )
    first_logins = (
        logins.withColumn("_rn", F.row_number().over(login_window))
        .filter(F.col("_rn") == 1)
        .select(
            "player_id",
            F.to_date("event_time").alias("dt"),
            F.col("ip_region").alias("region"),
            "platform",
        )
        .filter(range_filter("dt", date_range))
    )

    activity = (
        session_events.select(
            "player_id",
            F.to_date("event_time").alias("active_dt"),
        )
        .distinct()
    )

    joined = first_logins
    for horizon in _RETENTION_HORIZONS:
        active = activity.select(
            F.col("player_id").alias(f"_player_{horizon}"),
            F.col("active_dt").alias(f"_active_dt_{horizon}"),
        )
        joined = joined.join(
            active,
            (F.col("player_id") == F.col(f"_player_{horizon}"))
            & (
                F.col(f"_active_dt_{horizon}")
                == F.date_add(F.col("dt"), horizon)
            ),
            "left",
        ).withColumn(
            f"_retained_{horizon}",
            F.col(f"_active_dt_{horizon}").isNotNull(),
        )

    grouped = joined.groupBy("dt", "region", "platform").agg(
        F.count(F.lit(1)).cast(LongType()).alias("cohort_players"),
        *[
            F.sum(
                F.when(F.col(f"_retained_{horizon}"), F.lit(1)).otherwise(
                    F.lit(0)
                )
            )
            .cast(LongType())
            .alias(f"_retained_sum_{horizon}")
            for horizon in _RETENTION_HORIZONS
        ],
    )

    selects = [
        F.col("dt"),
        F.col("region"),
        F.col("platform"),
        F.col("cohort_players"),
    ]
    for horizon in _RETENTION_HORIZONS:
        retained_name = f"d{horizon}_retained"
        rate_name = f"d{horizon}_retention_rate"
        if latest_event_date is None:
            retained = F.lit(None).cast(LongType())
        else:
            retained = F.when(
                F.lit(latest_event_date)
                >= F.date_add(F.col("dt"), horizon),
                F.col(f"_retained_sum_{horizon}"),
            ).otherwise(F.lit(None).cast(LongType()))
        selects.append(retained.alias(retained_name))
    # Compute rates from the already-projected retained columns in a second
    # select so the nullability/horizon rules are expressed once.
    with_retained = grouped.select(*selects)
    final_selects = [
        "dt",
        "region",
        "platform",
        "cohort_players",
    ]
    for horizon in _RETENTION_HORIZONS:
        retained_name = f"d{horizon}_retained"
        final_selects.append(retained_name)
    for horizon in _RETENTION_HORIZONS:
        retained_name = f"d{horizon}_retained"
        final_selects.append(
            _ratio(retained_name, "cohort_players").alias(
                f"d{horizon}_retention_rate"
            )
        )
    return with_retained.select(
        *final_selects,
        _updated_at_column(updated_at).alias("updated_at"),
    )


def compute_monetization_daily(
    purchases: DataFrame,
    session_events: DataFrame,
    date_range: DateRange,
    *,
    updated_at: datetime | None = None,
) -> DataFrame:
    """Rebuild daily monetization/ARPU metrics per currency."""

    updated_at = updated_at or datetime.now(UTC)
    purchase = F.col("event_type") == "purchase"
    refund = F.col("event_type") == "refund"
    amount_cents = F.col("amount_cents").cast(LongType())

    transactions = (
        purchases.filter(range_filter(F.to_date("event_time"), date_range))
        .groupBy(
            F.to_date("event_time").alias("dt"),
            "region",
            "platform",
            "currency",
        )
        .agg(
            F.countDistinct(F.when(purchase, F.col("player_id")))
            .cast(LongType())
            .alias("paying_players"),
            F.count(F.when(purchase, F.lit(1)))
            .cast(LongType())
            .alias("purchase_count"),
            F.count(F.when(refund, F.lit(1)))
            .cast(LongType())
            .alias("refund_count"),
            F.coalesce(F.sum(F.when(purchase, amount_cents)), F.lit(0))
            .cast(LongType())
            .alias("gross_revenue_cents"),
            F.coalesce(F.sum(F.when(refund, amount_cents)), F.lit(0))
            .cast(LongType())
            .alias("refund_amount_cents"),
        )
    )

    active = (
        session_events.filter(
            range_filter(F.to_date("event_time"), date_range)
        )
        .groupBy(
            F.to_date("event_time").alias("dt"),
            F.col("ip_region").alias("region"),
            "platform",
        )
        .agg(
            F.countDistinct("player_id")
            .cast(LongType())
            .alias("active_players")
        )
    )

    joined = transactions.join(
        active, on=["dt", "region", "platform"], how="left"
    ).withColumn(
        "active_players",
        F.coalesce(F.col("active_players"), F.lit(0)).cast(LongType()),
    )
    with_net = joined.withColumn(
        "net_revenue_cents",
        (
            F.col("gross_revenue_cents") - F.col("refund_amount_cents")
        ).cast(LongType()),
    )
    with_ratios = with_net.select(
        "dt",
        "region",
        "platform",
        "currency",
        "active_players",
        "paying_players",
        "purchase_count",
        "refund_count",
        "gross_revenue_cents",
        "refund_amount_cents",
        "net_revenue_cents",
        _ratio("net_revenue_cents", "active_players").alias(
            "arpdau_cents"
        ),
        _ratio("gross_revenue_cents", "paying_players").alias(
            "arppu_cents"
        ),
        _ratio("paying_players", "active_players").alias(
            "payer_conversion_rate"
        ),
        _ratio("refund_count", "purchase_count").alias("refund_rate"),
        _ratio("refund_amount_cents", "gross_revenue_cents").alias(
            "refund_amount_rate"
        ),
    )
    return with_ratios.select(
        *BATCH_GOLD_COLUMNS[MONETIZATION_DAILY_TABLE][:-1],
        _updated_at_column(updated_at).alias("updated_at"),
    )


def compute_matchmaking_quality_daily(
    match_events: DataFrame,
    game_modes: DataFrame | None,
    date_range: DateRange,
    *,
    updated_at: datetime | None = None,
) -> DataFrame:
    """Rebuild daily matchmaking quality metrics."""

    updated_at = updated_at or datetime.now(UTC)
    match_found = F.col("event_type") == "match_found"
    match_ended = F.col("event_type") == "match_ended"

    grouped = (
        match_events.filter(
            range_filter(F.to_date("event_time"), date_range)
        )
        .groupBy(
            F.to_date("event_time").alias("dt"),
            "region",
            "game_id",
            "mode",
        )
        .agg(
            F.max(F.col("ranked").cast(IntegerType()))
            .cast("boolean")
            .alias("event_ranked"),
            F.count(
                F.when(F.col("event_type") == "queue_joined", F.lit(1))
            )
            .cast(LongType())
            .alias("queue_joined"),
            F.countDistinct(F.when(match_found, F.col("match_id")))
            .cast(LongType())
            .alias("matches_found"),
            F.countDistinct(
                F.when(
                    F.col("event_type") == "match_started",
                    F.col("match_id"),
                )
            )
            .cast(LongType())
            .alias("matches_started"),
            F.countDistinct(F.when(match_ended, F.col("match_id")))
            .cast(LongType())
            .alias("matches_ended"),
            F.count(
                F.when(
                    match_found & F.col("queue_time_ms").isNotNull(),
                    F.lit(1),
                )
            )
            .cast(LongType())
            .alias("queue_time_samples"),
            F.percentile_approx(
                F.when(match_found, F.col("queue_time_ms")), 0.5, 10000
            )
            .cast(DoubleType())
            .alias("queue_time_p50_ms"),
            F.percentile_approx(
                F.when(match_found, F.col("queue_time_ms")), 0.95, 10000
            )
            .cast(DoubleType())
            .alias("queue_time_p95_ms"),
            F.max(F.when(match_found, F.col("queue_time_ms")))
            .cast(DoubleType())
            .alias("queue_time_max_ms"),
            F.percentile_approx(
                F.when(match_ended, F.col("duration_ms")), 0.5, 10000
            )
            .cast(DoubleType())
            .alias("match_duration_p50_ms"),
            F.percentile_approx(
                F.when(match_ended, F.col("duration_ms")), 0.95, 10000
            )
            .cast(DoubleType())
            .alias("match_duration_p95_ms"),
        )
    )

    if game_modes is None:
        enriched = grouped.withColumn(
            "max_team_size", F.lit(None).cast(IntegerType())
        ).withColumn("ranked", F.col("event_ranked"))
    else:
        dims = game_modes.select(
            "game_id",
            "mode",
            F.col("ranked").alias("_dim_ranked"),
            F.col("max_team_size")
            .cast(IntegerType())
            .alias("_dim_max_team_size"),
        )
        joined = grouped.join(dims, on=["game_id", "mode"], how="left")
        enriched = joined.withColumn(
            "ranked", F.coalesce(F.col("_dim_ranked"), F.col("event_ranked"))
        ).withColumn(
            "max_team_size",
            F.col("_dim_max_team_size").cast(IntegerType()),
        )

    with_rates = enriched.select(
        "dt",
        "region",
        "game_id",
        "mode",
        "ranked",
        "max_team_size",
        "queue_joined",
        "matches_found",
        "matches_started",
        "matches_ended",
        "queue_time_samples",
        "queue_time_p50_ms",
        "queue_time_p95_ms",
        "queue_time_max_ms",
        _ratio("matches_started", "matches_found").alias(
            "matches_start_rate"
        ),
        _ratio("matches_ended", "matches_started").alias(
            "matches_completion_rate"
        ),
        "match_duration_p50_ms",
        "match_duration_p95_ms",
    )
    return with_rates.select(
        *BATCH_GOLD_COLUMNS[MATCHMAKING_QUALITY_DAILY_TABLE][:-1],
        _updated_at_column(updated_at).alias("updated_at"),
    )


def write_batch_range(
    spark: SparkSession,
    frame: DataFrame,
    table: str,
    date_range: DateRange,
    *,
    gold_root: str = DEFAULT_GOLD_ROOT,
) -> None:
    """Replace only the requested ``dt`` range for a batch Gold table."""

    paths = batch_gold_paths(table, gold_root=gold_root)
    ensure_delta_table(
        spark,
        DeltaTableSpec(
            paths.gold,
            BATCH_GOLD_SCHEMAS[table],
            append_only=False,
            partition_columns=(BATCH_PARTITION_COLUMN,),
        ),
    )
    ordered = frame.select(
        *[F.col(column) for column in BATCH_GOLD_COLUMNS[table]]
    )
    predicate = (
        f"`{BATCH_PARTITION_COLUMN}` >= DATE'{date_range.start.isoformat()}' "
        f"AND `{BATCH_PARTITION_COLUMN}` <= DATE'{date_range.end.isoformat()}'"
    )
    (
        ordered.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", predicate)
        .save(paths.gold)
    )


def _read_optional_delta(
    spark: SparkSession, path: str
) -> DataFrame | None:
    if not path_exists(spark, path):
        return None
    return read_delta(spark, path)


def run_batch_gold(
    spark: SparkSession,
    date_range: DateRange,
    *,
    silver_root: str = DEFAULT_SILVER_ROOT,
    gold_root: str = DEFAULT_GOLD_ROOT,
    updated_at: datetime | None = None,
) -> dict[str, Any]:
    """Compute and replace the three daily batch Gold tables for a range."""

    updated_at = updated_at or datetime.now(UTC)

    def silver(topic: str) -> DataFrame:
        return read_delta(
            spark, silver_paths(topic, silver_root=silver_root).silver
        )

    session_events = silver(SESSION_TOPIC)
    purchases = silver(PURCHASES_TOPIC)
    match_events = silver(MATCH_TOPIC)
    game_modes = _read_optional_delta(
        spark, f"{silver_root.rstrip('/')}/dim_game_modes"
    )

    builders: dict[str, Callable[[], DataFrame]] = {
        RETENTION_COHORTS_TABLE: lambda: compute_retention_cohorts(
            session_events, date_range, updated_at=updated_at
        ),
        MONETIZATION_DAILY_TABLE: lambda: compute_monetization_daily(
            purchases,
            session_events,
            date_range,
            updated_at=updated_at,
        ),
        MATCHMAKING_QUALITY_DAILY_TABLE: (
            lambda: compute_matchmaking_quality_daily(
                match_events,
                game_modes,
                date_range,
                updated_at=updated_at,
            )
        ),
    }
    counts: dict[str, int] = {}
    for table, builder in builders.items():
        frame = builder()
        write_batch_range(
            spark, frame, table, date_range, gold_root=gold_root
        )
        paths = batch_gold_paths(table, gold_root=gold_root)
        counts[table] = (
            read_delta(spark, paths.gold)
            .filter(range_filter("dt", date_range))
            .count()
        )
    return {
        "start_date": date_range.start.isoformat(),
        "end_date": date_range.end.isoformat(),
        "updated_at": updated_at.isoformat(),
        "counts": counts,
        "gold_root": gold_root,
    }


__all__ = [
    "compute_matchmaking_quality_daily",
    "compute_monetization_daily",
    "compute_retention_cohorts",
    "range_filter",
    "run_batch_gold",
    "write_batch_range",
]
