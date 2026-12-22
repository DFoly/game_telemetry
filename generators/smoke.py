"""Kafka end-to-end smoke test for the session generator."""

from __future__ import annotations

import time
import uuid
from datetime import UTC, datetime

from .config import ScenarioConfig, load_config
from .contracts import SESSION_TOPIC, parse_session_event
from .runner import run_simulation
from .sinks import KafkaSink


def make_smoke_config() -> ScenarioConfig:
    """A short, deterministic scenario guaranteed to produce session traffic."""

    data = load_config().model_dump(mode="python")
    data.update(
        {
            "seed": 7,
            "producer_id": "sim-smoke",
            "start_time": datetime(2026, 1, 5, 18, 0, tzinfo=UTC),
            "duration_hours": 3.0,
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
                "existing_players": 120,
                "history_days": 3,
                "signups_per_day": 0,
                "secondary_device_probability": 0.0,
                "plan_weights": [{"name": "free", "weight": 1.0}],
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
            "lifetime_segments": [{"name": "smoke", "weight": 1.0, "min_days": 5, "max_days": 5}],
            "session": {
                "min_minutes": 5,
                "median_minutes": 20,
                "sigma": 0.2,
                "max_minutes": 30,
                "heartbeat_interval_seconds": 20,
                "heartbeat_jitter_seconds": 1,
                "rest_min_seconds": 60,
                "rest_max_seconds": 120,
            },
            "weekend_activity_multiplier": 1.0,
            "delivery": {"min_ingest_delay_ms": 1, "max_ingest_delay_ms": 20},
            "matchmaking": {
                "enabled": False,
                "queue_probability": 0.55,
                "queue_delay_min_seconds": 5.0,
                "queue_delay_max_seconds": 60.0,
                "post_match_delay_min_seconds": 15.0,
                "post_match_delay_max_seconds": 180.0,
                "tick_seconds": 2.0,
                "skill_window_initial": 0.5,
                "skill_window_max": 2.5,
                "skill_window_expansion_per_second": 0.03,
                "max_queue_seconds": 300.0,
                "match_start_delay_seconds": 6.0,
                "match_duration_min_seconds": 480.0,
                "match_duration_max_seconds": 1800.0,
            },
            "server_metrics": {
                "enabled": False,
                "interval_seconds": 30.0,
                "cpu_base_pct": 6.0,
                "cpu_load_span_pct": 70.0,
                "cpu_noise_pct": 1.5,
                "tick_rate_base_hz": 60.0,
                "tick_rate_load_drop_hz": 6.0,
                "tick_rate_noise_hz": 0.4,
                "ping_base_ms": 22.0,
                "ping_load_span_ms": 25.0,
                "ping_noise_ms": 4.0,
                "packet_loss_base_pct": 0.15,
                "packet_loss_load_span_pct": 1.2,
                "packet_loss_noise_pct": 0.15,
            },
            "gameplay": {"enabled": False},
            "cheaters": {"enabled": False},
            "purchases": {"enabled": False},
            "reports": {"enabled": False},
            "incidents": [],
        }
    )
    return ScenarioConfig.model_validate(data)


def run_kafka_smoke(bootstrap_servers: str, *, timeout_seconds: float = 30.0) -> int:
    """Produce session events to a temporary topic, consume and validate them."""

    from confluent_kafka import Consumer, KafkaError
    from confluent_kafka.admin import AdminClient, NewTopic

    config = make_smoke_config()
    prefix = f"smoke-{uuid.uuid4().hex[:8]}-"
    topic = prefix + SESSION_TOPIC
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})

    created = False
    try:
        futures = admin.create_topics(
            [NewTopic(topic, num_partitions=3, replication_factor=1)]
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
            raise RuntimeError("smoke run produced no session events")

        consumer = Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": f"smoke-consumer-{uuid.uuid4().hex[:8]}",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )
        consumer.subscribe([topic])
        messages = []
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
                messages.append(message)
        finally:
            consumer.close()

        if len(messages) != delivered:
            raise RuntimeError(f"expected {delivered} Kafka records, consumed {len(messages)}")

        event_types: set[str] = set()
        for message in messages:
            event = parse_session_event(message.value())
            key = message.key().decode("utf-8") if message.key() else None
            if message.topic() != topic:
                raise RuntimeError(f"unexpected topic: {message.topic()}")
            if key != event.payload.player_id:
                raise RuntimeError("Kafka key does not match player_id")
            if event.producer_id != config.producer_id:
                raise RuntimeError("producer_id mismatch")
            event_types.add(event.event_type)

        missing = {"login", "heartbeat", "logout"} - event_types
        if missing:
            raise RuntimeError(f"smoke run did not produce event types: {sorted(missing)}")
        return delivered
    finally:
        if created:
            futures = admin.delete_topics([topic])
            for future in futures.values():
                try:
                    future.result(timeout=10)
                except Exception:
                    pass
