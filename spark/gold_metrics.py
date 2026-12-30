"""Shared Gold metric transformations for streaming and reconciliation."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from spark.streaming.gold_model import (
    DEFAULT_FEATURE_WINDOW,
    DEFAULT_WINDOW_DURATION,
    AntiCheatThresholds,
)

_RULE_RESULT_SCHEMA = StructType(
    [
        StructField("flag_aim", BooleanType(), False),
        StructField("flag_info", BooleanType(), False),
        StructField("flag_reported", BooleanType(), False),
        StructField("flagged", BooleanType(), False),
        StructField(
            "flag_reasons",
            ArrayType(StringType()),
            False,
        ),
    ]
)

_ANTI_CHEAT_FEATURE_FIELDS = (
    "player_id",
    "event_time",
    "region",
    "kind",
    "shots_fired",
    "shots_hit",
    "headshot",
    "reaction_time_ms",
    "pre_aimed",
)


def evaluate_anti_cheat_rules(
    *,
    damage_events: int,
    accuracy: float,
    headshot_rate: float,
    mean_reaction_ms: float | None,
    pre_aim_ratio: float,
    reports_received: int,
    thresholds: AntiCheatThresholds,
) -> tuple[bool, bool, bool, bool, list[str]]:
    """Apply the baseline anti-cheat rules to one player-window summary.

    Returns ``(flag_aim, flag_info, flag_reported, flagged, reasons)`` with
    reasons in deterministic order.
    """

    sample_ok = damage_events >= thresholds.min_damage_events
    reaction_flagged = (
        mean_reaction_ms is not None
        and mean_reaction_ms <= thresholds.reaction_time_ms
    )

    aim_accuracy = (
        sample_ok and accuracy >= thresholds.aim_accuracy
    )
    aim_headshot = (
        sample_ok and headshot_rate >= thresholds.aim_headshot_rate
    )
    aim_reaction = sample_ok and reaction_flagged
    info_pre_aim = (
        sample_ok and pre_aim_ratio >= thresholds.info_pre_aim_ratio
    )
    info_reaction = sample_ok and reaction_flagged
    flag_reported = reports_received >= thresholds.min_reports

    flag_aim = aim_accuracy or aim_headshot or aim_reaction
    flag_info = info_pre_aim or info_reaction
    flagged = flag_aim or flag_info or flag_reported

    reasons: list[str] = []
    if aim_accuracy:
        reasons.append("aim:accuracy")
    if aim_headshot:
        reasons.append("aim:headshot")
    if aim_reaction:
        reasons.append("aim:reaction")
    if info_pre_aim:
        reasons.append("info:pre_aim")
    if info_reaction:
        reasons.append("info:reaction")
    if flag_reported:
        reasons.append("reported")

    return flag_aim, flag_info, flag_reported, flagged, reasons


def aggregate_live_ccu(
    session_events: DataFrame,
    *,
    window_duration: str = DEFAULT_WINDOW_DURATION,
) -> DataFrame:
    """Aggregate session event-time windows into live CCU metrics."""

    grouped = session_events.groupBy(
        F.window("event_time", window_duration),
        "ip_region",
        "platform",
    ).agg(
        # Structured Streaming rejects countDistinct; bounded window sets give
        # the same exact distinct counts without an unsupported aggregation.
        F.size(F.collect_set("session_id"))
        .cast(LongType())
        .alias("active_sessions"),
        F.size(F.collect_set("player_id"))
        .cast(LongType())
        .alias("active_players"),
        F.count(
            F.when(F.col("event_type") == "login", F.lit(1))
        ).alias("logins"),
        F.count(
            F.when(F.col("event_type") == "logout", F.lit(1))
        ).alias("logouts"),
        F.count(
            F.when(F.col("event_type") == "heartbeat", F.lit(1))
        ).alias("heartbeats"),
    )
    return grouped.select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        F.col("ip_region").alias("region"),
        "platform",
        "active_sessions",
        "active_players",
        "logins",
        "logouts",
        "heartbeats",
    )


def aggregate_live_revenue(
    purchases: DataFrame,
    *,
    window_duration: str = DEFAULT_WINDOW_DURATION,
) -> DataFrame:
    """Aggregate purchase/refund events into per-currency revenue windows."""

    purchase = F.col("event_type") == "purchase"
    refund = F.col("event_type") == "refund"
    amount_cents = F.col("amount_cents").cast(LongType())
    grouped = purchases.groupBy(
        F.window("event_time", window_duration),
        "region",
        "platform",
        "currency",
    ).agg(
        F.count(F.when(purchase, F.lit(1))).alias("purchase_count"),
        F.count(F.when(refund, F.lit(1))).alias("refund_count"),
        F.coalesce(F.sum(F.when(purchase, amount_cents)), F.lit(0))
        .cast(LongType())
        .alias("gross_revenue_cents"),
        F.coalesce(F.sum(F.when(refund, amount_cents)), F.lit(0))
        .cast(LongType())
        .alias("refund_amount_cents"),
    )
    return grouped.select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "region",
        "platform",
        "currency",
        "purchase_count",
        "refund_count",
        "gross_revenue_cents",
        "refund_amount_cents",
        (F.col("gross_revenue_cents") - F.col("refund_amount_cents"))
        .cast(LongType())
        .alias("net_revenue_cents"),
    )


def aggregate_live_matchmaking(
    match_events: DataFrame,
    *,
    window_duration: str = DEFAULT_WINDOW_DURATION,
) -> DataFrame:
    """Aggregate match lifecycle events into live matchmaking metrics."""

    match_found = F.col("event_type") == "match_found"
    grouped = match_events.groupBy(
        F.window("event_time", window_duration),
        "region",
        "game_id",
        "mode",
    ).agg(
        F.max(F.col("ranked").cast(IntegerType()))
        .cast(BooleanType())
        .alias("event_ranked"),
        F.count(
            F.when(F.col("event_type") == "queue_joined", F.lit(1))
        ).alias("queue_joined"),
        F.size(F.collect_set(F.when(match_found, F.col("match_id"))))
        .cast(LongType())
        .alias("matches_found"),
        F.size(
            F.collect_set(
                F.when(
                    F.col("event_type") == "match_started",
                    F.col("match_id"),
                )
            )
        )
        .cast(LongType())
        .alias("matches_started"),
        F.size(
            F.collect_set(
                F.when(
                    F.col("event_type") == "match_ended",
                    F.col("match_id"),
                )
            )
        )
        .cast(LongType())
        .alias("matches_ended"),
        F.count(
            F.when(match_found & F.col("queue_time_ms").isNotNull(), F.lit(1))
        ).alias("queue_time_samples"),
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
    )
    return grouped.select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "region",
        "game_id",
        "mode",
        "event_ranked",
        "queue_joined",
        "matches_found",
        "matches_started",
        "matches_ended",
        (F.col("matches_started") - F.col("matches_ended")).alias(
            "matches_in_progress"
        ),
        "queue_time_samples",
        "queue_time_p50_ms",
        "queue_time_p95_ms",
        "queue_time_max_ms",
    )


def enrich_live_matchmaking(
    metrics: DataFrame,
    game_modes: DataFrame | None,
) -> DataFrame:
    """Add game-mode dimension context with event fields as fallback."""

    if game_modes is None:
        enriched = metrics.withColumn(
            "max_team_size", F.lit(None).cast(IntegerType())
        ).withColumn("ranked", F.col("event_ranked"))
    else:
        dims = game_modes.select(
            "game_id",
            "mode",
            F.col("ranked").alias("_dim_ranked"),
            F.col("max_team_size").cast(IntegerType()).alias("_dim_max_team_size"),
        )
        joined = metrics.join(dims, on=["game_id", "mode"], how="left")
        enriched = joined.withColumn(
            "ranked",
            F.coalesce(F.col("_dim_ranked"), F.col("event_ranked")),
        ).withColumn(
            "max_team_size",
            F.col("_dim_max_team_size").cast(IntegerType()),
        )
    return enriched.select(
        "window_start",
        "window_end",
        "region",
        "game_id",
        "mode",
        "ranked",
        "max_team_size",
        "queue_joined",
        "matches_found",
        "matches_started",
        "matches_ended",
        "matches_in_progress",
        "queue_time_samples",
        "queue_time_p50_ms",
        "queue_time_p95_ms",
        "queue_time_max_ms",
    )


def aggregate_server_health(
    server_metrics: DataFrame,
    *,
    window_duration: str = DEFAULT_WINDOW_DURATION,
    snapshot_interval_seconds: float = 30.0,
) -> DataFrame:
    """Aggregate server metric snapshots into per-minute health metrics."""

    grouped = server_metrics.groupBy(
        F.window("event_time", window_duration),
        "server_id",
    ).agg(
        F.max("region").alias("event_region"),
        F.max("capacity").cast(IntegerType()).alias("event_capacity"),
        F.count(F.lit(1)).alias("snapshot_count"),
        F.percentile_approx("ping_ms", 0.95, 10000)
        .cast(DoubleType())
        .alias("ping_p95_ms"),
        F.avg("tick_rate_hz").cast(DoubleType()).alias("tick_rate_avg_hz"),
        F.avg("packet_loss_pct")
        .cast(DoubleType())
        .alias("packet_loss_avg_pct"),
        F.avg("cpu_pct").cast(DoubleType()).alias("cpu_avg_pct"),
        F.avg("player_count").cast(DoubleType()).alias("players_avg"),
        F.avg(
            F.col("player_count").cast(DoubleType())
            / F.col("capacity").cast(DoubleType())
        )
        .cast(DoubleType())
        .alias("_occupancy_fraction"),
        F.avg("active_matches")
        .cast(DoubleType())
        .alias("active_matches_avg"),
        F.max("active_matches").cast(LongType()).alias("active_matches_max"),
        F.count(
            F.when(F.col("degraded"), F.lit(1))
        ).alias("degraded_snapshots"),
    )
    return grouped.select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "server_id",
        "event_region",
        "event_capacity",
        "snapshot_count",
        "ping_p95_ms",
        "tick_rate_avg_hz",
        "packet_loss_avg_pct",
        "cpu_avg_pct",
        "players_avg",
        (F.col("_occupancy_fraction") * F.lit(100.0))
        .cast(DoubleType())
        .alias("occupancy_pct"),
        "active_matches_avg",
        "active_matches_max",
        "degraded_snapshots",
        (
            F.col("degraded_snapshots")
            * F.lit(float(snapshot_interval_seconds))
        )
        .cast(DoubleType())
        .alias("degraded_seconds"),
    )


def enrich_server_health(
    metrics: DataFrame,
    servers: DataFrame | None,
) -> DataFrame:
    """Add server dimension context with snapshot fields as fallback."""

    if servers is None:
        enriched = metrics.withColumn(
            "region", F.col("event_region")
        ).withColumn(
            "capacity", F.col("event_capacity").cast(IntegerType())
        )
    else:
        dims = servers.select(
            "server_id",
            F.col("region").alias("_dim_region"),
            F.col("capacity").cast(IntegerType()).alias("_dim_capacity"),
        )
        joined = metrics.join(dims, on=["server_id"], how="left")
        enriched = joined.withColumn(
            "region",
            F.coalesce(F.col("_dim_region"), F.col("event_region")),
        ).withColumn(
            "capacity",
            F.coalesce(
                F.col("_dim_capacity"),
                F.col("event_capacity").cast(IntegerType()),
            ),
        )
    return enriched.select(
        "window_start",
        "window_end",
        "server_id",
        "region",
        "capacity",
        "snapshot_count",
        "ping_p95_ms",
        "tick_rate_avg_hz",
        "packet_loss_avg_pct",
        "cpu_avg_pct",
        "players_avg",
        "occupancy_pct",
        "active_matches_avg",
        "active_matches_max",
        "degraded_snapshots",
        "degraded_seconds",
    )


def normalize_anti_cheat_events(
    gameplay_events: DataFrame,
    reports: DataFrame,
) -> DataFrame:
    """Normalize gameplay combat and report rows into one feature stream."""

    gameplay = gameplay_events.filter(
        F.col("event_type").isin("damage", "kill", "death")
    ).select(
        "player_id",
        "event_time",
        "region",
        F.col("event_type").alias("kind"),
        F.col("shots_fired").cast(LongType()).alias("shots_fired"),
        F.col("shots_hit").cast(LongType()).alias("shots_hit"),
        F.col("headshot").cast(BooleanType()).alias("headshot"),
        F.col("reaction_time_ms")
        .cast(LongType())
        .alias("reaction_time_ms"),
        F.col("pre_aimed").cast(BooleanType()).alias("pre_aimed"),
    )
    report_events = reports.select(
        F.col("target_id").alias("player_id"),
        "event_time",
        "region",
        F.lit("report").alias("kind"),
        F.lit(None).cast(LongType()).alias("shots_fired"),
        F.lit(None).cast(LongType()).alias("shots_hit"),
        F.lit(None).cast(BooleanType()).alias("headshot"),
        F.lit(None).cast(LongType()).alias("reaction_time_ms"),
        F.lit(None).cast(BooleanType()).alias("pre_aimed"),
    )
    return gameplay.unionByName(report_events).select(
        *_ANTI_CHEAT_FEATURE_FIELDS
    )


def _anti_cheat_rules_udf(thresholds: AntiCheatThresholds):
    return F.udf(
        lambda damage_events, accuracy, headshot_rate, mean_reaction_ms, pre_aim_ratio, reports_received: (
            evaluate_anti_cheat_rules(
                damage_events=int(damage_events),
                accuracy=float(accuracy),
                headshot_rate=float(headshot_rate),
                mean_reaction_ms=(
                    None
                    if mean_reaction_ms is None
                    else float(mean_reaction_ms)
                ),
                pre_aim_ratio=float(pre_aim_ratio),
                reports_received=int(reports_received),
                thresholds=thresholds,
            )
        ),
        _RULE_RESULT_SCHEMA,
    )


def aggregate_anti_cheat_features(
    feature_events: DataFrame,
    *,
    feature_window: str = DEFAULT_FEATURE_WINDOW,
    thresholds: AntiCheatThresholds | None = None,
) -> DataFrame:
    """Aggregate normalized feature events into per-player rule flags."""

    thresholds = thresholds or AntiCheatThresholds()
    damage = F.col("kind") == "damage"
    kill = F.col("kind") == "kill"
    grouped = feature_events.groupBy(
        F.window("event_time", feature_window),
        "player_id",
    ).agg(
        F.count(F.when(damage, F.lit(1))).alias("damage_events"),
        F.coalesce(
            F.sum(F.when(damage, F.col("shots_fired"))), F.lit(0)
        )
        .cast(LongType())
        .alias("shots_fired"),
        F.coalesce(
            F.sum(F.when(damage, F.col("shots_hit"))), F.lit(0)
        )
        .cast(LongType())
        .alias("shots_hit"),
        F.count(F.when(kill, F.lit(1))).alias("kills"),
        F.count(
            F.when(F.col("kind") == "death", F.lit(1))
        ).alias("deaths"),
        F.count(
            F.when(kill & F.col("headshot"), F.lit(1))
        ).alias("headshots"),
        F.count(
            F.when(damage & F.col("pre_aimed"), F.lit(1))
        ).alias("pre_aimed"),
        F.avg(F.when(damage, F.col("reaction_time_ms")))
        .cast(DoubleType())
        .alias("mean_reaction_ms"),
        F.count(
            F.when(F.col("kind") == "report", F.lit(1))
        ).alias("reports_received"),
        F.max("region").alias("region"),
    )
    rated = grouped.select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "player_id",
        "region",
        "damage_events",
        "shots_fired",
        "shots_hit",
        F.when(
            F.col("shots_fired") > 0,
            F.col("shots_hit").cast(DoubleType())
            / F.col("shots_fired").cast(DoubleType()),
        )
        .otherwise(F.lit(0.0))
        .alias("accuracy"),
        "kills",
        "deaths",
        "headshots",
        F.when(
            F.col("kills") > 0,
            F.col("headshots").cast(DoubleType())
            / F.col("kills").cast(DoubleType()),
        )
        .otherwise(F.lit(0.0))
        .alias("headshot_rate"),
        "pre_aimed",
        F.when(
            F.col("damage_events") > 0,
            F.col("pre_aimed").cast(DoubleType())
            / F.col("damage_events").cast(DoubleType()),
        )
        .otherwise(F.lit(0.0))
        .alias("pre_aim_ratio"),
        "mean_reaction_ms",
        "reports_received",
    )
    rules = _anti_cheat_rules_udf(thresholds)(
        F.col("damage_events"),
        F.col("accuracy"),
        F.col("headshot_rate"),
        F.col("mean_reaction_ms"),
        F.col("pre_aim_ratio"),
        F.col("reports_received"),
    )
    with_rules = rated.withColumn("_rules", rules)
    return with_rules.select(
        "window_start",
        "window_end",
        "player_id",
        "region",
        "damage_events",
        "shots_fired",
        "shots_hit",
        "accuracy",
        "kills",
        "deaths",
        "headshots",
        "headshot_rate",
        "pre_aimed",
        "pre_aim_ratio",
        "mean_reaction_ms",
        "reports_received",
        F.col("_rules.flag_aim").alias("flag_aim"),
        F.col("_rules.flag_info").alias("flag_info"),
        F.col("_rules.flag_reported").alias("flag_reported"),
        F.col("_rules.flagged").alias("flagged"),
        F.col("_rules.flag_reasons").alias("flag_reasons"),
    )


def enrich_anti_cheat_flags(
    features: DataFrame,
    players: DataFrame | None,
) -> DataFrame:
    """Add current player region/plan to anti-cheat rows."""

    if players is None:
        enriched = features.withColumn(
            "plan", F.lit(None).cast(StringType())
        )
    else:
        dims = players.select(
            "player_id",
            F.col("region").alias("_dim_region"),
            F.col("plan").alias("_dim_plan"),
        )
        joined = features.join(dims, on=["player_id"], how="left")
        enriched = joined.withColumn(
            "region",
            F.coalesce(F.col("_dim_region"), F.col("region")),
        ).withColumn("plan", F.col("_dim_plan"))
    return enriched.select(
        "window_start",
        "window_end",
        "player_id",
        "region",
        "plan",
        "damage_events",
        "shots_fired",
        "shots_hit",
        "accuracy",
        "kills",
        "deaths",
        "headshots",
        "headshot_rate",
        "pre_aimed",
        "pre_aim_ratio",
        "mean_reaction_ms",
        "reports_received",
        "flag_aim",
        "flag_info",
        "flag_reported",
        "flagged",
        "flag_reasons",
    )


__all__ = [
    "aggregate_anti_cheat_features",
    "aggregate_live_ccu",
    "aggregate_live_matchmaking",
    "aggregate_live_revenue",
    "aggregate_server_health",
    "enrich_anti_cheat_flags",
    "enrich_live_matchmaking",
    "enrich_server_health",
    "evaluate_anti_cheat_rules",
    "normalize_anti_cheat_events",
]
