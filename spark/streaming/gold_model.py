"""Schemas, locations, and serving contracts for streaming Gold tables."""

from __future__ import annotations

from dataclasses import dataclass
from types import MappingProxyType

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructType,
    TimestampType,
)

from spark.utils.schema import column_names, field, schema_ddl

DEFAULT_GOLD_ROOT = "s3a://gold"
DEFAULT_SILVER_ROOT = "s3a://silver"
DEFAULT_CHECKPOINT_ROOT = "s3a://checkpoints"
DEFAULT_WATERMARK_DELAY = "2 hours"
DEFAULT_WINDOW_DURATION = "1 minute"
DEFAULT_FEATURE_WINDOW = "1 hour"
DEFAULT_SNAPSHOT_INTERVAL_SECONDS = 30.0
GOLD_STREAM_ID_FILE = "_gold_stream_id"

LIVE_CCU_TABLE = "live_ccu_1m"
LIVE_MATCHMAKING_TABLE = "live_matchmaking_1m"
SERVER_HEALTH_TABLE = "server_health_1m"
LIVE_REVENUE_TABLE = "live_revenue_1m"
ANTI_CHEAT_TABLE = "anti_cheat_flags"
GOLD_TABLES = (
    LIVE_CCU_TABLE,
    LIVE_MATCHMAKING_TABLE,
    SERVER_HEALTH_TABLE,
    ANTI_CHEAT_TABLE,
    LIVE_REVENUE_TABLE,
)
SERVING_SCHEMA = "serving"

# PlayerTruth fields must never enter Gold or serving tables.
FORBIDDEN_TRUTH_COLUMNS = frozenset(
    {
        "true_skill",
        "activity_tier",
        "lifetime_days",
        "cheater_type",
        "cheat_intensity",
    }
)

LIVE_CCU_SCHEMA = StructType(
    [
        field("window_start", TimestampType()),
        field("window_end", TimestampType()),
        field("region", StringType()),
        field("platform", StringType()),
        field("active_sessions", LongType()),
        field("active_players", LongType()),
        field("logins", LongType()),
        field("logouts", LongType()),
        field("heartbeats", LongType()),
        field("updated_at", TimestampType()),
    ]
)

LIVE_MATCHMAKING_SCHEMA = StructType(
    [
        field("window_start", TimestampType()),
        field("window_end", TimestampType()),
        field("region", StringType()),
        field("game_id", StringType()),
        field("mode", StringType()),
        field("ranked", BooleanType()),
        field("max_team_size", IntegerType(), nullable=True),
        field("queue_joined", LongType()),
        field("matches_found", LongType()),
        field("matches_started", LongType()),
        field("matches_ended", LongType()),
        field("matches_in_progress", LongType()),
        field("queue_time_samples", LongType()),
        field("queue_time_p50_ms", DoubleType(), nullable=True),
        field("queue_time_p95_ms", DoubleType(), nullable=True),
        field("queue_time_max_ms", DoubleType(), nullable=True),
        field("updated_at", TimestampType()),
    ]
)

SERVER_HEALTH_SCHEMA = StructType(
    [
        field("window_start", TimestampType()),
        field("window_end", TimestampType()),
        field("server_id", StringType()),
        field("region", StringType()),
        field("capacity", IntegerType()),
        field("snapshot_count", LongType()),
        field("ping_p95_ms", DoubleType()),
        field("tick_rate_avg_hz", DoubleType()),
        field("packet_loss_avg_pct", DoubleType()),
        field("cpu_avg_pct", DoubleType()),
        field("players_avg", DoubleType()),
        field("occupancy_pct", DoubleType()),
        field("active_matches_avg", DoubleType()),
        field("active_matches_max", LongType()),
        field("degraded_snapshots", LongType()),
        field("degraded_seconds", DoubleType()),
        field("updated_at", TimestampType()),
    ]
)

LIVE_REVENUE_SCHEMA = StructType(
    [
        field("window_start", TimestampType()),
        field("window_end", TimestampType()),
        field("region", StringType()),
        field("platform", StringType()),
        field("currency", StringType()),
        field("purchase_count", LongType()),
        field("refund_count", LongType()),
        field("gross_revenue_cents", LongType()),
        field("refund_amount_cents", LongType()),
        field("net_revenue_cents", LongType()),
        field("updated_at", TimestampType()),
    ]
)

ANTI_CHEAT_FLAGS_SCHEMA = StructType(
    [
        field("window_start", TimestampType()),
        field("window_end", TimestampType()),
        field("player_id", StringType()),
        field("region", StringType()),
        field("plan", StringType(), nullable=True),
        field("damage_events", LongType()),
        field("shots_fired", LongType()),
        field("shots_hit", LongType()),
        field("accuracy", DoubleType()),
        field("kills", LongType()),
        field("deaths", LongType()),
        field("headshots", LongType()),
        field("headshot_rate", DoubleType()),
        field("pre_aimed", LongType()),
        field("pre_aim_ratio", DoubleType()),
        field("mean_reaction_ms", DoubleType(), nullable=True),
        field("reports_received", LongType()),
        field("flag_aim", BooleanType()),
        field("flag_info", BooleanType()),
        field("flag_reported", BooleanType()),
        field("flagged", BooleanType()),
        field(
            "flag_reasons",
            ArrayType(StringType()),
        ),
        field("updated_at", TimestampType()),
    ]
)

GOLD_SCHEMAS = MappingProxyType(
    {
        LIVE_CCU_TABLE: LIVE_CCU_SCHEMA,
        LIVE_MATCHMAKING_TABLE: LIVE_MATCHMAKING_SCHEMA,
        SERVER_HEALTH_TABLE: SERVER_HEALTH_SCHEMA,
        ANTI_CHEAT_TABLE: ANTI_CHEAT_FLAGS_SCHEMA,
        LIVE_REVENUE_TABLE: LIVE_REVENUE_SCHEMA,
    }
)
GOLD_COLUMNS = MappingProxyType(
    {
        table: column_names(schema)
        for table, schema in GOLD_SCHEMAS.items()
    }
)
GOLD_DDL = MappingProxyType(
    {
        table: schema_ddl(schema)
        for table, schema in GOLD_SCHEMAS.items()
    }
)

# Delta Gold primary keys and Postgres serving primary keys differ only for
# anti_cheat_flags: Delta keeps per-window history while serving keeps the
# latest window per player.
GOLD_PRIMARY_KEYS = MappingProxyType(
    {
        LIVE_CCU_TABLE: ("window_start", "region", "platform"),
        LIVE_MATCHMAKING_TABLE: ("window_start", "region", "game_id", "mode"),
        SERVER_HEALTH_TABLE: ("window_start", "server_id"),
        ANTI_CHEAT_TABLE: ("window_start", "player_id"),
        LIVE_REVENUE_TABLE: (
            "window_start",
            "region",
            "platform",
            "currency",
        ),
    }
)
SERVING_PRIMARY_KEYS = MappingProxyType(
    {
        LIVE_CCU_TABLE: ("window_start", "region", "platform"),
        LIVE_MATCHMAKING_TABLE: ("window_start", "region", "game_id", "mode"),
        SERVER_HEALTH_TABLE: ("window_start", "server_id"),
        ANTI_CHEAT_TABLE: ("player_id",),
        LIVE_REVENUE_TABLE: (
            "window_start",
            "region",
            "platform",
            "currency",
        ),
    }
)
GOLD_METRIC_COLUMNS = MappingProxyType(
    {
        table: tuple(
            column
            for column in GOLD_COLUMNS[table]
            if column not in GOLD_PRIMARY_KEYS[table]
            and column != "updated_at"
        )
        for table in GOLD_TABLES
    }
)

ANTI_CHEAT_LATEST_CONDITION = (
    f"EXCLUDED.window_start >= "
    f"{SERVING_SCHEMA}.{ANTI_CHEAT_TABLE}.window_start"
)
SERVING_CONFLICT_CONDITIONS = MappingProxyType(
    {ANTI_CHEAT_TABLE: ANTI_CHEAT_LATEST_CONDITION}
)


@dataclass(frozen=True, slots=True)
class GoldPaths:
    """Storage locations owned by one Gold streaming query."""

    table: str
    gold: str
    checkpoint: str


def gold_paths(
    table: str,
    *,
    gold_root: str = DEFAULT_GOLD_ROOT,
    checkpoint_root: str = DEFAULT_CHECKPOINT_ROOT,
) -> GoldPaths:
    if table not in GOLD_TABLES:
        raise ValueError(f"unknown Gold table: {table!r}")
    gold_root = gold_root.rstrip("/")
    checkpoint_root = checkpoint_root.rstrip("/")
    return GoldPaths(
        table=table,
        gold=f"{gold_root}/{table}",
        checkpoint=f"{checkpoint_root}/gold/{table}",
    )


@dataclass(frozen=True, slots=True)
class AntiCheatThresholds:
    """Anti-cheat rule thresholds tuned against hidden truth (ADR 0003)."""

    min_damage_events: int = 8
    aim_accuracy: float = 0.45
    aim_headshot_rate: float = 0.45
    reaction_time_ms: float = 350.0
    info_pre_aim_ratio: float = 0.40
    min_reports: int = 3


__all__ = [
    "ANTI_CHEAT_FLAGS_SCHEMA",
    "ANTI_CHEAT_LATEST_CONDITION",
    "ANTI_CHEAT_TABLE",
    "AntiCheatThresholds",
    "DEFAULT_CHECKPOINT_ROOT",
    "DEFAULT_FEATURE_WINDOW",
    "DEFAULT_GOLD_ROOT",
    "DEFAULT_SILVER_ROOT",
    "DEFAULT_SNAPSHOT_INTERVAL_SECONDS",
    "DEFAULT_WATERMARK_DELAY",
    "DEFAULT_WINDOW_DURATION",
    "FORBIDDEN_TRUTH_COLUMNS",
    "GOLD_COLUMNS",
    "GOLD_DDL",
    "GOLD_METRIC_COLUMNS",
    "GOLD_PRIMARY_KEYS",
    "GOLD_SCHEMAS",
    "GOLD_STREAM_ID_FILE",
    "GOLD_TABLES",
    "GoldPaths",
    "LIVE_CCU_SCHEMA",
    "LIVE_CCU_TABLE",
    "LIVE_MATCHMAKING_SCHEMA",
    "LIVE_MATCHMAKING_TABLE",
    "LIVE_REVENUE_SCHEMA",
    "LIVE_REVENUE_TABLE",
    "SERVING_CONFLICT_CONDITIONS",
    "SERVING_PRIMARY_KEYS",
    "SERVING_SCHEMA",
    "SERVER_HEALTH_SCHEMA",
    "SERVER_HEALTH_TABLE",
    "gold_paths",
]
