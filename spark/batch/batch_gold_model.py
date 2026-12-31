"""Schemas, locations, and naming rules for batch Gold tables."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
from types import MappingProxyType

from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructType,
    TimestampType,
)

from spark.utils.schema import column_names, field, schema_ddl

DEFAULT_SILVER_ROOT = "s3a://silver"
DEFAULT_GOLD_ROOT = "s3a://gold"
DEFAULT_BRONZE_ROOT = "s3a://bronze"

RETENTION_COHORTS_TABLE = "retention_cohorts"
MONETIZATION_DAILY_TABLE = "monetization_daily"
MATCHMAKING_QUALITY_DAILY_TABLE = "matchmaking_quality_daily"
STREAMING_BATCH_RECONCILIATION_TABLE = "streaming_batch_reconciliation"

BATCH_DAILY_TABLES = (
    RETENTION_COHORTS_TABLE,
    MONETIZATION_DAILY_TABLE,
    MATCHMAKING_QUALITY_DAILY_TABLE,
)
BATCH_GOLD_TABLES = (
    *BATCH_DAILY_TABLES,
    STREAMING_BATCH_RECONCILIATION_TABLE,
)
BATCH_PARTITION_COLUMN = "dt"

FORBIDDEN_TRUTH_COLUMNS = frozenset(
    {
        "true_skill",
        "activity_tier",
        "lifetime_days",
        "cheater_type",
        "cheat_intensity",
    }
)

RETENTION_COHORTS_SCHEMA = StructType(
    [
        field("dt", DateType()),
        field("region", StringType()),
        field("platform", StringType()),
        field("cohort_players", LongType()),
        field("d1_retained", LongType(), nullable=True),
        field("d7_retained", LongType(), nullable=True),
        field("d30_retained", LongType(), nullable=True),
        field("d1_retention_rate", DoubleType(), nullable=True),
        field("d7_retention_rate", DoubleType(), nullable=True),
        field("d30_retention_rate", DoubleType(), nullable=True),
        field("updated_at", TimestampType()),
    ]
)

MONETIZATION_DAILY_SCHEMA = StructType(
    [
        field("dt", DateType()),
        field("region", StringType()),
        field("platform", StringType()),
        field("currency", StringType()),
        field("active_players", LongType()),
        field("paying_players", LongType()),
        field("purchase_count", LongType()),
        field("refund_count", LongType()),
        field("gross_revenue_cents", LongType()),
        field("refund_amount_cents", LongType()),
        field("net_revenue_cents", LongType()),
        field("arpdau_cents", DoubleType(), nullable=True),
        field("arppu_cents", DoubleType(), nullable=True),
        field("payer_conversion_rate", DoubleType(), nullable=True),
        field("refund_rate", DoubleType(), nullable=True),
        field("refund_amount_rate", DoubleType(), nullable=True),
        field("updated_at", TimestampType()),
    ]
)

MATCHMAKING_QUALITY_DAILY_SCHEMA = StructType(
    [
        field("dt", DateType()),
        field("region", StringType()),
        field("game_id", StringType()),
        field("mode", StringType()),
        field("ranked", BooleanType()),
        field("max_team_size", IntegerType(), nullable=True),
        field("queue_joined", LongType()),
        field("matches_found", LongType()),
        field("matches_started", LongType()),
        field("matches_ended", LongType()),
        field("queue_time_samples", LongType()),
        field("queue_time_p50_ms", DoubleType(), nullable=True),
        field("queue_time_p95_ms", DoubleType(), nullable=True),
        field("queue_time_max_ms", DoubleType(), nullable=True),
        field("matches_start_rate", DoubleType(), nullable=True),
        field("matches_completion_rate", DoubleType(), nullable=True),
        field("match_duration_p50_ms", DoubleType(), nullable=True),
        field("match_duration_p95_ms", DoubleType(), nullable=True),
        field("updated_at", TimestampType()),
    ]
)

STREAMING_BATCH_RECONCILIATION_SCHEMA = StructType(
    [
        field("dt", DateType()),
        field("metric_group", StringType()),
        field("dimension_key", StringType()),
        field("metric_name", StringType()),
        field("batch_value", DoubleType()),
        field("streaming_value", DoubleType()),
        field("absolute_delta", DoubleType()),
        field("tolerance", DoubleType()),
        field("passed", BooleanType()),
        field("checked_at", TimestampType()),
    ]
)

BATCH_GOLD_SCHEMAS = MappingProxyType(
    {
        RETENTION_COHORTS_TABLE: RETENTION_COHORTS_SCHEMA,
        MONETIZATION_DAILY_TABLE: MONETIZATION_DAILY_SCHEMA,
        MATCHMAKING_QUALITY_DAILY_TABLE: MATCHMAKING_QUALITY_DAILY_SCHEMA,
        STREAMING_BATCH_RECONCILIATION_TABLE: (
            STREAMING_BATCH_RECONCILIATION_SCHEMA
        ),
    }
)
BATCH_GOLD_COLUMNS = MappingProxyType(
    {
        table: column_names(schema)
        for table, schema in BATCH_GOLD_SCHEMAS.items()
    }
)
BATCH_GOLD_DDL = MappingProxyType(
    {
        table: schema_ddl(schema)
        for table, schema in BATCH_GOLD_SCHEMAS.items()
    }
)
BATCH_PRIMARY_KEYS = MappingProxyType(
    {
        RETENTION_COHORTS_TABLE: ("dt", "region", "platform"),
        MONETIZATION_DAILY_TABLE: (
            "dt",
            "region",
            "platform",
            "currency",
        ),
        MATCHMAKING_QUALITY_DAILY_TABLE: ("dt", "region", "game_id", "mode"),
        STREAMING_BATCH_RECONCILIATION_TABLE: (
            "dt",
            "metric_group",
            "dimension_key",
            "metric_name",
        ),
    }
)
# Timestamp audit columns are excluded from business-value comparisons.
BATCH_AUDIT_COLUMNS = MappingProxyType(
    {
        RETENTION_COHORTS_TABLE: ("updated_at",),
        MONETIZATION_DAILY_TABLE: ("updated_at",),
        MATCHMAKING_QUALITY_DAILY_TABLE: ("updated_at",),
        STREAMING_BATCH_RECONCILIATION_TABLE: ("checked_at",),
    }
)


@dataclass(frozen=True, slots=True)
class BatchPaths:
    """Delta location owned by one batch Gold table."""

    table: str
    gold: str


def batch_gold_paths(
    table: str,
    *,
    gold_root: str = DEFAULT_GOLD_ROOT,
) -> BatchPaths:
    if table not in BATCH_GOLD_TABLES:
        raise ValueError(f"unknown batch Gold table: {table!r}")
    return BatchPaths(
        table=table,
        gold=f"{gold_root.rstrip('/')}/{table}",
    )


@dataclass(frozen=True, slots=True)
class DateRange:
    """Inclusive UTC date range."""

    start: date
    end: date

    def includes(self, value: date) -> bool:
        return self.start <= value <= self.end

    def dates(self) -> tuple[date, ...]:
        days = (self.end - self.start).days
        return tuple(
            self.start + timedelta(days=offset)
            for offset in range(days + 1)
        )


def parse_date(value: str, *, label: str = "date") -> date:
    """Parse an ISO ``YYYY-MM-DD`` date."""

    try:
        parsed = date.fromisoformat(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"invalid {label} {value!r}; expected YYYY-MM-DD"
        ) from exc
    return parsed


def parse_date_range(start: str, end: str) -> DateRange:
    """Validate an inclusive ISO date range."""

    start_date = parse_date(start, label="start_date")
    end_date = parse_date(end, label="end_date")
    if start_date > end_date:
        raise ValueError(
            f"start_date {start_date.isoformat()} is after "
            f"end_date {end_date.isoformat()}"
        )
    return DateRange(start=start_date, end=end_date)


__all__ = [
    "BATCH_AUDIT_COLUMNS",
    "BATCH_DAILY_TABLES",
    "BATCH_GOLD_COLUMNS",
    "BATCH_GOLD_DDL",
    "BATCH_GOLD_SCHEMAS",
    "BATCH_GOLD_TABLES",
    "BATCH_PARTITION_COLUMN",
    "BATCH_PRIMARY_KEYS",
    "BatchPaths",
    "DEFAULT_BRONZE_ROOT",
    "DEFAULT_GOLD_ROOT",
    "DEFAULT_SILVER_ROOT",
    "DateRange",
    "FORBIDDEN_TRUTH_COLUMNS",
    "MATCHMAKING_QUALITY_DAILY_SCHEMA",
    "MATCHMAKING_QUALITY_DAILY_TABLE",
    "MONETIZATION_DAILY_SCHEMA",
    "MONETIZATION_DAILY_TABLE",
    "RETENTION_COHORTS_SCHEMA",
    "RETENTION_COHORTS_TABLE",
    "STREAMING_BATCH_RECONCILIATION_SCHEMA",
    "STREAMING_BATCH_RECONCILIATION_TABLE",
    "batch_gold_paths",
    "parse_date",
    "parse_date_range",
]
