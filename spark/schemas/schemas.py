"""Spark schemas mirroring the generator's Pydantic event contracts."""

from __future__ import annotations

from types import MappingProxyType

from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from generators.contracts import (
    GAMEPLAY_TOPIC,
    MATCH_TOPIC,
    PURCHASES_TOPIC,
    REPORTS_TOPIC,
    SERVER_METRICS_TOPIC,
    SESSION_TOPIC,
)
from spark.utils.schema import field as schema_field


def _string(name: str, *, nullable: bool = False) -> StructField:
    return schema_field(name, StringType(), nullable=nullable)


def _integer(name: str, *, nullable: bool = False) -> StructField:
    return schema_field(name, LongType(), nullable=nullable)


def _float(name: str, *, nullable: bool = False) -> StructField:
    return schema_field(name, DoubleType(), nullable=nullable)


def _boolean(name: str, *, nullable: bool = False) -> StructField:
    return schema_field(name, BooleanType(), nullable=nullable)


def _timestamp(name: str, *, nullable: bool = False) -> StructField:
    return schema_field(name, TimestampType(), nullable=nullable)


SESSION_PAYLOAD = StructType(
    [
        _string("player_id"),
        _string("session_id"),
        _string("device_id"),
        _string("platform"),
        _string("client_version"),
        _string("ip_region"),
        _integer("heartbeat_seq", nullable=True),
        _string("reason", nullable=True),
        _integer("session_duration_ms", nullable=True),
    ]
)

MATCH_PAYLOAD = StructType(
    [
        _string("player_id"),
        _string("session_id"),
        _string("game_id"),
        _string("mode"),
        _string("region"),
        _boolean("ranked"),
        _string("queue_ticket_id", nullable=True),
        _string("match_id", nullable=True),
        _integer("queue_time_ms", nullable=True),
        _string("server_id", nullable=True),
        _string("team_id", nullable=True),
        _integer("duration_ms", nullable=True),
        _boolean("won", nullable=True),
    ]
)

GAMEPLAY_PAYLOAD = StructType(
    [
        _string("player_id"),
        _string("session_id"),
        _string("match_id"),
        _string("team_id"),
        _string("game_id"),
        _string("mode"),
        _string("region"),
        _string("server_id"),
        _string("weapon", nullable=True),
        _boolean("headshot", nullable=True),
        _integer("reaction_time_ms", nullable=True),
        _boolean("pre_aimed", nullable=True),
        _string("engagement_id", nullable=True),
        _string("target_id", nullable=True),
        _integer("damage", nullable=True),
        _integer("shots_fired", nullable=True),
        _integer("shots_hit", nullable=True),
        _string("victim_id", nullable=True),
        _string("killer_id", nullable=True),
        _integer("points", nullable=True),
        _string("reason", nullable=True),
        _integer("score_after", nullable=True),
        _string("item", nullable=True),
        _integer("quantity", nullable=True),
    ]
)

PURCHASES_PAYLOAD = StructType(
    [
        _string("player_id"),
        _string("session_id"),
        _string("transaction_id"),
        _string("sku"),
        _string("product_type"),
        _integer("quantity"),
        _integer("amount_cents"),
        _string("currency"),
        _string("region"),
        _string("platform"),
        _string("payment_method", nullable=True),
        _string("reason", nullable=True),
    ]
)

REPORTS_PAYLOAD = StructType(
    [
        _string("reporter_id"),
        _string("target_id"),
        _string("match_id"),
        _string("game_id"),
        _string("mode"),
        _string("region"),
        _string("reason"),
        _string("source"),
    ]
)

SERVER_METRICS_PAYLOAD = StructType(
    [
        _string("server_id"),
        _string("region"),
        _integer("player_count"),
        _integer("capacity"),
        _integer("active_matches"),
        _float("cpu_pct"),
        _float("tick_rate_hz"),
        _float("ping_ms"),
        _float("packet_loss_pct"),
        _boolean("degraded"),
    ]
)

ENVELOPE_FIELDS = [
    _string("event_id"),
    _string("event_type"),
    _timestamp("event_time"),
    _timestamp("ingest_time"),
    StructField("schema_version", IntegerType(), False),
    _string("producer_id"),
]

PAYLOAD_SCHEMAS = MappingProxyType(
    {
        SESSION_TOPIC: SESSION_PAYLOAD,
        MATCH_TOPIC: MATCH_PAYLOAD,
        GAMEPLAY_TOPIC: GAMEPLAY_PAYLOAD,
        PURCHASES_TOPIC: PURCHASES_PAYLOAD,
        REPORTS_TOPIC: REPORTS_PAYLOAD,
        SERVER_METRICS_TOPIC: SERVER_METRICS_PAYLOAD,
    }
)

TOPIC_SCHEMAS = MappingProxyType(
    {
        topic: StructType([*ENVELOPE_FIELDS, StructField("payload", payload, False)])
        for topic, payload in PAYLOAD_SCHEMAS.items()
    }
)


def schema_for_topic(topic: str) -> StructType:
    """Return the typed schema for a known event topic."""

    try:
        return TOPIC_SCHEMAS[topic]
    except KeyError as exc:
        raise ValueError(f"unknown topic: {topic!r}") from exc
