"""Kafka end-to-end smoke test covering every event topic."""

from __future__ import annotations

import json
import time
import uuid
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime

from .config import ScenarioConfig, load_config
from .contracts import (
    GAMEPLAY_TOPIC,
    MATCH_TOPIC,
    PURCHASES_TOPIC,
    REPORTS_TOPIC,
    SERVER_METRICS_TOPIC,
    SESSION_TOPIC,
    event_key,
    parse_event,
)
from .runner import run_simulation
from .sinks import KafkaSink

SMOKE_TOPICS = (
    SESSION_TOPIC,
    MATCH_TOPIC,
    GAMEPLAY_TOPIC,
    PURCHASES_TOPIC,
    REPORTS_TOPIC,
    SERVER_METRICS_TOPIC,
)

REQUIRED_EVENT_TYPES = {
    SESSION_TOPIC: {"login", "heartbeat", "logout"},
    MATCH_TOPIC: {"queue_joined", "match_found", "match_started", "match_ended"},
    GAMEPLAY_TOPIC: {"damage", "kill", "death", "score", "item_use"},
    PURCHASES_TOPIC: {"purchase", "refund"},
    REPORTS_TOPIC: {"player_report"},
    SERVER_METRICS_TOPIC: {"snapshot"},
}

SMOKE_HOUR_WEIGHTS = [0.0] * 24
for _hour in (18, 19, 20):
    SMOKE_HOUR_WEIGHTS[_hour] = 1.0


@dataclass(frozen=True, slots=True)
class ConsumedMessage:
    """The subset of a Kafka message needed by the smoke validator."""

    topic: str
    key: str | None
    value: bytes
    timestamp_ms: int


def make_smoke_config(*, noise: bool = False) -> ScenarioConfig:
    """A short, deterministic scenario guaranteed to exercise every topic."""

    data = load_config().model_dump(mode="python")
    delivery: dict[str, object] = {
        "min_ingest_delay_ms": 1,
        "max_ingest_delay_ms": 20,
    }
    if noise:
        delivery.update(
            {
                "duplicate_probability": 0.04,
                "duplicate_delay_min_ms": 50,
                "duplicate_delay_max_ms": 500,
                "late_flush_probability": 0.03,
                "late_flush_min_seconds": 60.0,
                "late_flush_max_seconds": 180.0,
                "clock_skew_probability": 0.03,
                "clock_skew_max_ms": 500,
                "malformed_probability": 0.01,
                "schema_change_probability": 0.01,
            }
        )
    data.update(
        {
            "seed": 7,
            "producer_id": "sim-smoke",
            "start_time": datetime(2026, 1, 5, 18, 0, tzinfo=UTC),
            "duration_hours": 4.0,
            "warmup_minutes": 0,
            "regions": [
                {
                    "name": "smoke",
                    "timezone": "UTC",
                    "weight": 1.0,
                    "countries": ["DE"],
                    "server_count": 1,
                    "server_capacity": 100,
                }
            ],
            "platforms": [{"name": "pc", "weight": 1.0, "operating_systems": ["Linux"]}],
            "client_versions": [{"name": "1.0.0", "weight": 1.0}],
            "modes": [
                {
                    "game_id": "arena",
                    "mode": "casual_5v5",
                    "max_team_size": 5,
                    "ranked": False,
                    "weight": 1.0,
                }
            ],
            "population": {
                "existing_players": 240,
                "history_days": 3,
                "signups_per_day": 0,
                "secondary_device_probability": 0.0,
                "plan_weights": [
                    {"name": "free", "weight": 0.8},
                    {"name": "plus", "weight": 0.2},
                ],
                "birth_year_buckets": ["1990-1999"],
            },
            "activity_tiers": [
                {
                    "name": "all",
                    "weight": 1.0,
                    "daily_play_probability": 1.0,
                    "session_count_probs": [1.0],
                }
            ],
            "lifetime_segments": [
                {"name": "smoke", "weight": 1.0, "min_days": 5, "max_days": 5}
            ],
            "session": {
                "min_minutes": 15,
                "median_minutes": 25,
                "sigma": 0.25,
                "max_minutes": 40,
                "heartbeat_interval_seconds": 60,
                "heartbeat_jitter_seconds": 1,
                "rest_min_seconds": 60,
                "rest_max_seconds": 120,
            },
            "hour_weights": SMOKE_HOUR_WEIGHTS,
            "weekend_activity_multiplier": 1.0,
            "delivery": delivery,
            "matchmaking": {
                "enabled": True,
                "queue_probability": 1.0,
                "queue_delay_min_seconds": 0.0,
                "queue_delay_max_seconds": 5.0,
                "post_match_delay_min_seconds": 5.0,
                "post_match_delay_max_seconds": 30.0,
                "tick_seconds": 1.0,
                "skill_window_initial": 10.0,
                "skill_window_max": 10.0,
                "skill_window_expansion_per_second": 0.0,
                "max_queue_seconds": 600.0,
                "match_start_delay_seconds": 1.0,
                "match_duration_min_seconds": 240.0,
                "match_duration_max_seconds": 360.0,
            },
            "server_metrics": {
                "enabled": True,
                "interval_seconds": 60.0,
            },
            "gameplay": {
                "enabled": True,
                "engagements_per_player_minute": 0.8,
                "item_use_per_player_minute": 0.5,
            },
            "cheaters": {
                "enabled": True,
                "prevalence": 0.15,
            },
            "purchases": {
                "enabled": True,
                "session_purchase_probability": 0.35,
                "max_purchases_per_session": 2,
                "plan_multipliers": {"free": 1.0, "plus": 2.0},
                "activity_multipliers": {"all": 1.0},
                "refund_probability": 0.5,
                "refund_delay_min_minutes": 1.0,
                "refund_delay_max_minutes": 10.0,
                "default_currency": "USD",
                "currency_by_region": {"smoke": "USD"},
            },
            "reports": {
                "enabled": True,
                "report_probability": 0.35,
                "cheater_target_weight": 5.0,
                "cheater_report_multiplier": 5.0,
                "delay_min_seconds": 5.0,
                "delay_max_seconds": 60.0,
            },
            "incidents": [],
        }
    )
    return ScenarioConfig.model_validate(data)


def validate_smoke_messages(
    messages: list[ConsumedMessage],
    config: ScenarioConfig,
    *,
    noisy: bool = False,
) -> list[str]:
    """Check keys, timestamps, contracts and expected noise from consumed records."""

    errors: list[str] = []
    if not messages:
        return ["smoke consumed no records"]

    topic_counts: Counter[str] = Counter()
    event_types: dict[str, set[str]] = defaultdict(set)
    by_event_id: dict[str, list[ConsumedMessage]] = defaultdict(list)
    malformed = 0
    schema_changed = 0
    invalid = 0
    normal = 0

    for message in messages:
        topic = message.topic
        topic_counts[topic] += 1
        if topic not in SMOKE_TOPICS:
            errors.append(f"unexpected topic {topic!r}")
            continue
        try:
            event = parse_event(topic, message.value)
        except Exception:
            try:
                data = json.loads(message.value)
            except (ValueError, UnicodeDecodeError):
                malformed += 1
            else:
                if (
                    isinstance(data, dict)
                    and data.get("schema_version") != config.schema_version
                ):
                    schema_changed += 1
                else:
                    invalid += 1
            continue

        if event.schema_version != config.schema_version:
            schema_changed += 1
            continue
        normal += 1
        event_types[topic].add(event.event_type)
        expected_key = event_key(topic, event)
        if message.key != expected_key:
            errors.append(
                f"{topic} key {message.key!r} does not match {expected_key!r}"
            )
        expected_timestamp = int(event.ingest_time.timestamp() * 1000)
        if message.timestamp_ms != expected_timestamp:
            errors.append(
                f"{topic} timestamp {message.timestamp_ms} does not match "
                f"ingest_time {expected_timestamp}"
            )
        if event.producer_id != config.producer_id:
            errors.append(
                f"{topic} producer_id {event.producer_id!r} does not match "
                f"{config.producer_id!r}"
            )
        by_event_id[event.event_id].append(message)

    for topic in SMOKE_TOPICS:
        if topic_counts[topic] == 0:
            errors.append(f"no records consumed from {topic}")

    duplicate_records = 0
    for event_id, group in by_event_id.items():
        if len(group) == 1:
            continue
        duplicate_records += len(group) - 1
        signatures = {
            (message.topic, message.key, message.value, message.timestamp_ms)
            for message in group
        }
        if len(signatures) != 1:
            errors.append(f"duplicate event {event_id} changed key, value or timestamp")

    if noisy:
        if malformed == 0:
            errors.append("noisy smoke produced no malformed records")
        if schema_changed == 0:
            errors.append("noisy smoke produced no schema-changed records")
        if invalid:
            errors.append(
                f"noisy smoke produced {invalid} invalid but recognisable records"
            )
        if duplicate_records == 0:
            errors.append("noisy smoke produced no duplicate records")
        if normal == 0:
            errors.append("noisy smoke produced no valid records")
    else:
        if malformed or schema_changed or invalid:
            errors.append("strict smoke produced malformed or schema-changed records")
        if duplicate_records:
            errors.append("strict smoke produced duplicate records")
        for topic, required in REQUIRED_EVENT_TYPES.items():
            missing = required - event_types[topic]
            if missing:
                errors.append(
                    f"{topic} missing event types: {', '.join(sorted(missing))}"
                )
    return errors


def run_kafka_smoke(
    bootstrap_servers: str,
    *,
    timeout_seconds: float = 60.0,
    noisy: bool = False,
) -> int:
    """Produce every topic to temporary Kafka topics, consume and validate them."""

    from confluent_kafka import Consumer, KafkaError
    from confluent_kafka.admin import AdminClient, NewTopic

    config = make_smoke_config(noise=noisy)
    prefix = f"smoke-{uuid.uuid4().hex[:8]}-"
    topics = [prefix + topic for topic in SMOKE_TOPICS]
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})

    created = False
    try:
        futures = admin.create_topics(
            [NewTopic(topic, num_partitions=3, replication_factor=1) for topic in topics]
        )
        for future in futures.values():
            future.result(timeout=10)
        created = True

        sink = KafkaSink(
            bootstrap_servers,
            client_id="game-telemetry-generator-smoke",
            topic_prefix=prefix,
        )
        run_simulation(config, sink, speed=0.0)
        delivered = sink.delivered
        if delivered == 0:
            raise RuntimeError("smoke run produced no records")

        consumer = Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": f"smoke-consumer-{uuid.uuid4().hex[:8]}",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )
        consumer.subscribe(topics)
        messages: list[ConsumedMessage] = []
        deadline = time.monotonic() + timeout_seconds
        try:
            while len(messages) < delivered and time.monotonic() < deadline:
                message = consumer.poll(0.5)
                if message is None:
                    continue
                if message.error():
                    if message.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    raise RuntimeError(f"Kafka consume error: {message.error()}")
                key = message.key().decode("utf-8") if message.key() else None
                _, timestamp_ms = message.timestamp()
                value = message.value()
                if value is None:
                    raise RuntimeError("Kafka message has no value")
                messages.append(
                    ConsumedMessage(
                        topic=message.topic().removeprefix(prefix),
                        key=key,
                        value=value,
                        timestamp_ms=int(timestamp_ms) if timestamp_ms is not None else -1,
                    )
                )
        finally:
            consumer.close()

        if len(messages) != delivered:
            raise RuntimeError(
                f"expected {delivered} Kafka records, consumed {len(messages)}"
            )
        errors = validate_smoke_messages(messages, config, noisy=noisy)
        if errors:
            raise RuntimeError("Kafka smoke validation failed: " + "; ".join(errors[:8]))
        return delivered
    finally:
        if created:
            futures = admin.delete_topics(topics)
            for future in futures.values():
                try:
                    future.result(timeout=10)
                except Exception:
                    pass
