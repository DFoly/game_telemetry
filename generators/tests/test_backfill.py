"""Final runner checks: all-topic output, backfill, replay, pacing and Kafka."""

from __future__ import annotations

import sys
import types
from collections import Counter, defaultdict
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

import yaml

from generators import clock as clock_module
from generators.backfill import (
    backfill_summary,
    read_backfill_dump,
    replay_backfill_dump,
    validate_backfill_dump,
)
from generators.config import ScenarioConfig
from generators.contracts import (
    GAMEPLAY_TOPIC,
    MATCH_TOPIC,
    PURCHASES_TOPIC,
    REPORTS_TOPIC,
    SERVER_METRICS_TOPIC,
    SESSION_TOPIC,
    SessionLoginEvent,
    SessionLoginPayload,
    event_key,
    parse_event,
    serialize_event,
)
from generators.producer import main
from generators.runner import run_simulation
from generators.sinks import FileSink, KafkaSink, MemorySink, Record
from generators.smoke import (
    ConsumedMessage,
    make_smoke_config,
    validate_smoke_messages,
)
from generators.tests.helpers import modify_section, tiny_config
from generators.validation import (
    validate_delivery_noise,
    validate_gameplay_events,
    validate_match_events,
    validate_purchase_events,
    validate_report_events,
    validate_server_capacity,
    validate_server_metrics,
    validate_session_events,
)

ALL_TOPICS = {
    SESSION_TOPIC,
    MATCH_TOPIC,
    GAMEPLAY_TOPIC,
    PURCHASES_TOPIC,
    REPORTS_TOPIC,
    SERVER_METRICS_TOPIC,
}
HIDDEN_FIELDS = {
    "true_skill",
    "cheater_type",
    "cheat_intensity",
    "activity_tier",
    "lifetime_days",
}


class RawCollector:
    def __init__(self) -> None:
        self.messages: list[tuple[str, str | None, bytes, datetime]] = []

    def publish_raw(
        self,
        *,
        topic: str,
        key: str | None,
        value: bytes,
        timestamp: datetime,
    ) -> None:
        self.messages.append((topic, key, value, timestamp))

    def close(self) -> None:
        pass


class FakeProducer:
    instances: list["FakeProducer"] = []

    def __init__(self, config: dict[str, object]) -> None:
        self.config = config
        self.calls: list[tuple[str, dict[str, Any]]] = []
        FakeProducer.instances.append(self)

    def produce(self, topic: str, **options: Any) -> None:
        self.calls.append((topic, options))

    def poll(self, _timeout: float) -> None:
        pass

    def flush(self, _timeout: float) -> int:
        return 0


def _full_config(*, noise: bool = False) -> ScenarioConfig:
    weights = [0.0] * 24
    weights[18] = 1.0
    weights[19] = 1.0
    config = tiny_config()
    config = config.with_overrides(
        start_time=datetime(2026, 1, 5, 18, 0, tzinfo=UTC),
        duration_hours=2.5,
        hour_weights=weights,
    )
    config = modify_section(config, "population", existing_players=160)
    config = modify_section(
        config,
        "session",
        min_minutes=20,
        median_minutes=30,
        sigma=0.2,
        max_minutes=40,
        heartbeat_interval_seconds=120,
    )
    config = modify_section(
        config,
        "matchmaking",
        enabled=True,
        queue_probability=1.0,
        queue_delay_min_seconds=0.0,
        queue_delay_max_seconds=5.0,
        post_match_delay_min_seconds=5.0,
        post_match_delay_max_seconds=30.0,
        tick_seconds=1.0,
        skill_window_initial=10.0,
        skill_window_max=10.0,
        skill_window_expansion_per_second=0.0,
        max_queue_seconds=600.0,
        match_start_delay_seconds=1.0,
        match_duration_min_seconds=240.0,
        match_duration_max_seconds=300.0,
    )
    config = modify_section(config, "server_metrics", enabled=True, interval_seconds=60.0)
    config = modify_section(
        config,
        "gameplay",
        enabled=True,
        engagements_per_player_minute=0.8,
        item_use_per_player_minute=0.5,
    )
    config = modify_section(config, "cheaters", enabled=True, prevalence=0.2)
    config = modify_section(
        config,
        "purchases",
        enabled=True,
        session_purchase_probability=0.4,
        max_purchases_per_session=2,
        plan_multipliers={"free": 1.0, "plus": 2.0},
        activity_multipliers={"all": 1.0},
        refund_probability=0.5,
        refund_delay_min_minutes=1.0,
        refund_delay_max_minutes=10.0,
        currency_by_region={"test-region": "EUR"},
    )
    config = modify_section(
        config,
        "reports",
        enabled=True,
        report_probability=0.35,
        cheater_target_weight=6.0,
        cheater_report_multiplier=5.0,
        delay_min_seconds=5.0,
        delay_max_seconds=60.0,
    )
    if noise:
        config = modify_section(
            config,
            "delivery",
            min_ingest_delay_ms=1,
            max_ingest_delay_ms=20,
            duplicate_probability=0.1,
            duplicate_delay_min_ms=50,
            duplicate_delay_max_ms=400,
            late_flush_probability=0.08,
            late_flush_min_seconds=120.0,
            late_flush_max_seconds=300.0,
            clock_skew_probability=0.05,
            clock_skew_max_ms=500,
            malformed_probability=0.02,
            schema_change_probability=0.02,
        )
    return config


def _grouped(records: list[Record]) -> dict[str, list[Any]]:
    grouped: dict[str, list[Any]] = defaultdict(list)
    for record in records:
        grouped[record.topic].append(record.event)
    return grouped


def _small_config() -> ScenarioConfig:
    weights = [0.0] * 24
    weights[17] = 1.0
    weights[18] = 1.0
    config = tiny_config()
    config = config.with_overrides(
        start_time=datetime(2026, 1, 5, 18, 0, tzinfo=UTC),
        duration_hours=1.0,
        warmup_minutes=60,
        hour_weights=weights,
    )
    config = modify_section(config, "population", existing_players=20)
    config = modify_section(
        config,
        "session",
        heartbeat_interval_seconds=600,
        heartbeat_jitter_seconds=1,
    )
    return config


def test_full_topic_output_and_all_validators_pass() -> None:
    config = _full_config()
    sink = MemorySink()
    world = run_simulation(config, sink, speed=0.0)
    records = sink.records
    grouped = _grouped(records)

    assert set(grouped) == ALL_TOPICS
    assert validate_delivery_noise(records, config) == []
    assert validate_session_events(grouped[SESSION_TOPIC], require_complete=False) == []
    assert (
        validate_match_events(grouped[MATCH_TOPIC], world.dims, require_complete=False)
        == []
    )
    assert validate_server_capacity(grouped[MATCH_TOPIC], world.dims) == []
    assert validate_server_metrics(grouped[SERVER_METRICS_TOPIC], world.dims) == []
    assert (
        validate_gameplay_events(
            grouped[GAMEPLAY_TOPIC],
            grouped[MATCH_TOPIC],
            world.dims,
            config=config,
            require_complete=False,
        )
        == []
    )
    assert (
        validate_purchase_events(
            grouped[PURCHASES_TOPIC],
            grouped[SESSION_TOPIC],
            world.dims,
            config=config,
            require_complete=False,
        )
        == []
    )
    assert (
        validate_report_events(
            grouped[REPORTS_TOPIC],
            grouped[MATCH_TOPIC],
            world.dims,
            config=config,
            require_complete=False,
        )
        == []
    )

    event_types: dict[str, set[str]] = defaultdict(set)
    seen_ids: set[str] = set()
    for record in records:
        event = parse_event(record.topic, record.wire_value)
        assert event == record.event
        assert record.key == event_key(record.topic, event)
        assert event.event_id not in seen_ids
        seen_ids.add(event.event_id)
        event_types[record.topic].add(event.event_type)
        serialized = record.wire_value.decode("utf-8")
        for hidden_field in HIDDEN_FIELDS:
            assert hidden_field not in serialized

    assert event_types[SESSION_TOPIC] == {"login", "heartbeat", "logout"}
    assert event_types[MATCH_TOPIC] == {
        "queue_joined",
        "match_found",
        "match_started",
        "match_ended",
    }
    assert event_types[GAMEPLAY_TOPIC] == {
        "damage",
        "kill",
        "death",
        "score",
        "item_use",
    }
    assert event_types[PURCHASES_TOPIC] == {"purchase", "refund"}
    assert event_types[REPORTS_TOPIC] == {"player_report"}
    assert event_types[SERVER_METRICS_TOPIC] == {"snapshot"}


def test_noisy_file_backfill_is_reproducible_valid_and_replayable(tmp_path) -> None:
    config = _full_config(noise=True)
    first_dir = tmp_path / "first"
    second_dir = tmp_path / "second"
    first_sink = FileSink(first_dir, run_id="backfill")
    first_world = run_simulation(config, first_sink, speed=0.0)
    second_sink = FileSink(second_dir, run_id="backfill")
    run_simulation(config, second_sink, speed=0.0)

    assert first_world.events_duplicated > 0
    assert first_world.events_corrupted > 0
    assert first_world.events_late > 0

    first_files = sorted(
        path.relative_to(first_dir) for path in first_dir.rglob("*.jsonl")
    )
    second_files = sorted(
        path.relative_to(second_dir) for path in second_dir.rglob("*.jsonl")
    )
    assert first_files == second_files
    assert first_files
    for relative in first_files:
        assert (first_dir / relative).read_bytes() == (second_dir / relative).read_bytes()

    dump = read_backfill_dump(first_dir, config)
    assert dump.errors == ()
    summary = backfill_summary(dump)
    assert summary.normal > 0
    assert summary.duplicates > 0
    assert summary.malformed > 0
    assert summary.schema_changed > 0
    assert summary.invalid == 0
    assert set(summary.by_topic) == ALL_TOPICS
    assert validate_backfill_dump(dump, config) == []

    collector = RawCollector()
    replay = replay_backfill_dump(dump, collector, config)
    assert replay.files == summary.files
    assert replay.replayed == summary.normal
    assert replay.skipped_corrupt == summary.malformed + summary.schema_changed
    assert len(collector.messages) == replay.replayed

    replay_ids: Counter[str] = Counter()
    for topic, key, value, timestamp in collector.messages:
        event = parse_event(topic, value)
        assert key == event_key(topic, event)
        assert timestamp == event.ingest_time
        replay_ids[event.event_id] += 1
    assert any(count > 1 for count in replay_ids.values())


def test_validate_backfill_flags_unexpected_noise_and_bad_paths(tmp_path) -> None:
    config = _small_config()
    dump_dir = tmp_path / "dump"
    sink = FileSink(dump_dir, run_id="quiet")
    run_simulation(config, sink, speed=0.0)
    session_file = next(dump_dir.glob("topic=session_events/dt=*/part-quiet.jsonl"))
    with session_file.open("ab") as handle:
        handle.write(b'{"event_id":"broken","payload":{\n')

    errors = validate_backfill_dump(dump_dir, config)
    assert any("unexpected malformed JSON" in error for error in errors)

    stray = tmp_path / "stray.jsonl"
    stray.write_text("{}\n", encoding="utf-8")
    stray_dump = read_backfill_dump(tmp_path, config)
    assert any("unexpected dump path: stray.jsonl" in error for error in stray_dump.errors)

    empty_dump = read_backfill_dump(tmp_path / "missing", config)
    assert any("does not exist" in error for error in empty_dump.errors)


def test_smoke_config_exercises_all_topics_in_strict_and_noisy_modes() -> None:
    for noisy in (False, True):
        config = make_smoke_config(noise=noisy)
        sink = MemorySink()
        world = run_simulation(config, sink, speed=0.0)
        messages = [
            ConsumedMessage(
                topic=record.topic,
                key=record.key,
                value=record.wire_value,
                timestamp_ms=int(record.event.ingest_time.timestamp() * 1000),
            )
            for record in sink.records
        ]
        assert set(record.topic for record in sink.records) == ALL_TOPICS
        assert validate_smoke_messages(messages, config, noisy=noisy) == []
        if noisy:
            assert world.events_duplicated > 0
            assert world.events_corrupted > 0
            assert world.events_late > 0


def test_kafka_sink_uses_ingest_timestamp_and_preserves_duplicates(
    monkeypatch,
) -> None:
    FakeProducer.instances.clear()
    monkeypatch.setitem(
        sys.modules,
        "confluent_kafka",
        types.SimpleNamespace(Producer=FakeProducer),
    )
    event_time = datetime(2026, 1, 5, 18, 0, tzinfo=UTC)
    ingest_time = event_time + timedelta(milliseconds=75)
    event = SessionLoginEvent(
        event_id="evt-1",
        event_type="login",
        event_time=event_time,
        ingest_time=ingest_time,
        schema_version=1,
        producer_id="producer",
        payload=SessionLoginPayload(
            player_id="p_1",
            session_id="s_1",
            device_id="d_1",
            platform="pc",
            client_version="1.0.0",
            ip_region="eu-west",
        ),
    )
    record = Record(topic=SESSION_TOPIC, key="p_1", event=event)
    duplicate = replace(record, duplicate=True)
    assert duplicate.event.event_id == record.event.event_id

    sink = KafkaSink(
        "localhost:9092",
        client_id="test-client",
        topic_prefix="prefix-",
    )
    sink.publish(record)
    sink.publish(duplicate)
    sink.publish_raw(
        topic=PURCHASES_TOPIC,
        key="p_2",
        value=b"raw",
        timestamp=ingest_time,
    )
    sink.close()

    producer = FakeProducer.instances[0]
    assert len(producer.calls) == 3
    first_topic, first_options = producer.calls[0]
    second_topic, second_options = producer.calls[1]
    assert first_topic == second_topic == "prefix-" + SESSION_TOPIC
    assert first_options["key"] == second_options["key"] == b"p_1"
    assert first_options["value"] == second_options["value"] == serialize_event(event)
    expected_ms = int(ingest_time.timestamp() * 1000)
    assert first_options["timestamp"] == second_options["timestamp"] == expected_ms
    third_topic, third_options = producer.calls[2]
    assert third_topic == "prefix-" + PURCHASES_TOPIC
    assert third_options["key"] == b"p_2"
    assert third_options["value"] == b"raw"
    assert third_options["timestamp"] == expected_ms


def test_accelerated_and_realtime_pacing_match_fast_output(monkeypatch) -> None:
    config = _small_config()

    def run_at_speed(speed: float) -> tuple[MemorySink, Any, list[float]]:
        now = [100.0]
        sleeps: list[float] = []

        def monotonic() -> float:
            return now[0]

        def sleep(seconds: float) -> None:
            sleeps.append(seconds)
            now[0] += seconds

        monkeypatch.setattr(clock_module.time, "monotonic", monotonic)
        monkeypatch.setattr(clock_module.time, "sleep", sleep)
        sink = MemorySink()
        world = run_simulation(config, sink, speed=speed)
        return sink, world, sleeps

    fast_sink, fast_world, fast_sleeps = run_at_speed(0.0)
    accelerated_sink, accelerated_world, accelerated_sleeps = run_at_speed(1800.0)
    live_sink, live_world, live_sleeps = run_at_speed(1.0)

    def wire(sink: MemorySink) -> list[tuple[str, str, bytes]]:
        return [
            (record.topic, record.key, record.wire_value)
            for record in sink.records
        ]

    assert fast_sleeps == []
    assert fast_world.events_suppressed > 0
    assert accelerated_world.events_suppressed == fast_world.events_suppressed
    assert live_world.events_suppressed == fast_world.events_suppressed
    assert wire(accelerated_sink) == wire(fast_sink) == wire(live_sink)

    duration_seconds = config.duration_hours * 3600
    assert sum(accelerated_sleeps) <= duration_seconds / 1800.0 + 1.0
    assert sum(live_sleeps) <= duration_seconds + 1.0


def test_simulate_cli_overrides_and_run_id(tmp_path) -> None:
    config = _small_config()
    config_path = tmp_path / "scenario.yaml"
    config_path.write_text(
        yaml.safe_dump(config.model_dump(mode="json"), sort_keys=False),
        encoding="utf-8",
    )
    output_dir = tmp_path / "raw"
    code = main(
        [
            "simulate",
            "--config",
            str(config_path),
            "--sink",
            "file",
            "--output-dir",
            str(output_dir),
            "--start",
            "2026-01-05T18:00:00Z",
            "--duration-hours",
            "0.75",
            "--warmup-minutes",
            "0",
            "--seed",
            "99",
            "--producer-id",
            "cli-producer",
            "--run-id",
            "cli-run",
        ]
    )
    assert code == 0
    files = sorted(output_dir.glob("*/dt=*/part-cli-run.jsonl"))
    assert files
    parsed = [
        parse_event(
            path.parent.parent.name.removeprefix("topic="),
            line,
        )
        for path in files
        for line in path.read_text(encoding="utf-8").splitlines()
    ]
    assert parsed
    assert all(event.producer_id == "cli-producer" for event in parsed)
    assert all(
        datetime(2026, 1, 5, 18, 0, tzinfo=UTC)
        <= event.event_time
        < datetime(2026, 1, 5, 18, 45, tzinfo=UTC)
        for event in parsed
    )
    assert all(
        event.ingest_time < datetime(2026, 1, 5, 18, 45, tzinfo=UTC)
        for event in parsed
    )


def test_validate_dump_cli_accepts_a_valid_quiet_dump(tmp_path) -> None:
    config = _small_config()
    dump_dir = tmp_path / "dump"
    sink = FileSink(dump_dir, run_id="cli")
    run_simulation(config, sink, speed=0.0)

    config_path = tmp_path / "scenario.yaml"
    config_path.write_text(
        yaml.safe_dump(config.model_dump(mode="json"), sort_keys=False),
        encoding="utf-8",
    )
    code = main(
        [
            "validate-dump",
            "--input-dir",
            str(dump_dir),
            "--config",
            str(config_path),
        ]
    )
    assert code == 0
