"""Contracts, deterministic dimensions, engine and sink tests."""

from __future__ import annotations

import json
from dataclasses import fields
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
from pydantic import ValidationError

from generators import clock as clock_module
from generators.clock import Pacer
from generators.config import load_config
from generators.contracts import (
    SESSION_TOPIC,
    SessionHeartbeatEvent,
    SessionHeartbeatPayload,
    SessionLogoutEvent,
    event_id_for,
    parse_session_event,
    serialize_event,
    stable_uuid,
)
from generators.dims import generate_dimensions
from generators.entities import Player
from generators.runner import run_simulation
from generators.sinks import FileSink, MemorySink
from generators.tests.helpers import modify_section, tiny_config
from generators.validation import validate_session_events


def test_demo_config_loads() -> None:
    config = load_config()
    assert config.start_time.tzinfo is not None
    assert len(config.hour_weights) == 24
    assert config.end_time > config.start_time


def test_event_contract_roundtrip_and_strict_fields() -> None:
    event_time = datetime(2026, 1, 5, 18, 0, tzinfo=UTC)
    payload = SessionHeartbeatPayload(
        player_id="p_000001",
        session_id="s1",
        device_id="d1",
        platform="pc",
        client_version="1.0.0",
        ip_region="eu-west",
        heartbeat_seq=1,
    )
    event = SessionHeartbeatEvent(
        event_id=event_id_for("producer", SESSION_TOPIC, "s1:heartbeat:1"),
        event_type="heartbeat",
        event_time=event_time,
        ingest_time=event_time + timedelta(milliseconds=50),
        schema_version=1,
        producer_id="producer",
        payload=payload,
    )
    raw = serialize_event(event)
    assert parse_session_event(raw) == event

    bad = json.loads(raw)
    bad["payload"]["unexpected"] = "nope"
    with pytest.raises(ValidationError):
        parse_session_event(json.dumps(bad))

    with pytest.raises(ValidationError):
        SessionLogoutEvent(
            event_id=event.event_id,
            event_type="logout",
            event_time=event_time,
            ingest_time=event.ingest_time,
            schema_version=1,
            producer_id="producer",
            payload=payload,
        )


def test_deterministic_ids() -> None:
    first = event_id_for("producer-a", SESSION_TOPIC, "s1:login")
    assert UUID(first)
    assert first == event_id_for("producer-a", SESSION_TOPIC, "s1:login")
    assert first != event_id_for("producer-b", SESSION_TOPIC, "s1:login")
    assert first != event_id_for("producer-a", SESSION_TOPIC, "s1:logout")
    assert first != event_id_for("producer-a", "match_events", "s1:login")
    assert stable_uuid("session", 1, "s1") == stable_uuid("session", 1, "s1")


def test_dimensions_and_hidden_truth_are_separate() -> None:
    config = tiny_config()
    config = modify_section(config, "population", existing_players=20, signups_per_day=24)
    config = modify_section(config, "population", secondary_device_probability=1.0)
    dims = generate_dimensions(config)

    assert len(dims.players) == 20 + 48  # 48 hours at 24 signups/day
    assert set(dims.players) == set(dims.hidden_truth)
    assert set(dims.devices_by_player) == set(dims.players)
    assert all(len(devices) == 2 for devices in dims.devices_by_player.values())
    assert dims.servers[0].region == "test-region"
    assert dims.modes[0].max_team_size == 5

    public_fields = {field.name for field in fields(Player)}
    assert not public_fields & {"true_skill", "activity_tier", "lifetime_days"}
    for truth in dims.hidden_truth.values():
        assert -3.0 <= truth.true_skill <= 3.0
        assert truth.lifetime_days >= 1


def test_same_seed_is_byte_for_byte_reproducible() -> None:
    config = tiny_config()
    config = modify_section(config, "population", existing_players=30)
    config = modify_section(config, "session", heartbeat_interval_seconds=600)

    first = MemorySink()
    run_simulation(config, first, speed=0.0)
    second = MemorySink()
    run_simulation(config, second, speed=0.0)

    first_wire = [(r.topic, r.key, serialize_event(r.event)) for r in first.records]
    second_wire = [(r.topic, r.key, serialize_event(r.event)) for r in second.records]
    assert first_wire
    assert first_wire == second_wire

    different_seed = config.with_overrides(seed=config.seed + 1)
    third = MemorySink()
    run_simulation(different_seed, third, speed=0.0)
    third_wire = [(r.topic, r.key, serialize_event(r.event)) for r in third.records]
    assert third_wire != first_wire


def test_file_sink_layout_roundtrip_and_window_filter(tmp_path) -> None:
    config = tiny_config()
    config = modify_section(config, "population", existing_players=40)
    config = modify_section(config, "session", heartbeat_interval_seconds=600)
    sink = FileSink(tmp_path, run_id="engine-test")
    world = run_simulation(config, sink, speed=0.0)

    files = sorted(tmp_path.glob("topic=session_events/dt=*/part-engine-test.jsonl"))
    assert len(files) == 2  # a 48-hour window covers two UTC dates
    assert sink.published == world.events_emitted > 0
    assert sink.closed

    seen_ids: set[str] = set()
    for path in files:
        expected_date = path.parent.name.removeprefix("dt=")
        for line in path.read_text(encoding="utf-8").splitlines():
            data = json.loads(line)
            event = parse_session_event(line)
            assert event.event_time.astimezone(UTC).strftime("%Y-%m-%d") == expected_date
            assert event.event_time >= config.start_time
            assert event.ingest_time >= event.event_time
            assert event.event_id not in seen_ids
            seen_ids.add(event.event_id)
            for secret in ("true_skill", "lifetime_days", "activity_tier"):
                assert secret not in data["payload"]
    assert len(seen_ids) == sink.published
    assert len(validate_session_events([parse_session_event(line) for p in files for line in p.read_text().splitlines()])) == 0


def test_pacer_fast_forwards_warmup_then_waits_at_speed(monkeypatch) -> None:
    publish_start = datetime(2026, 1, 5, 18, 0, tzinfo=UTC)
    sleeps: list[float] = []
    monkeypatch.setattr(clock_module.time, "sleep", sleeps.append)
    pacer = Pacer(publish_start, speed=1.0)

    pacer.wait_until(publish_start - timedelta(minutes=30))
    assert sleeps == []

    pacer.wait_until(publish_start + timedelta(seconds=5))
    assert len(sleeps) == 1
    assert 4.9 <= sleeps[0] <= 5.1

    # Fast mode never sleeps.
    sleeps.clear()
    Pacer(publish_start, speed=0.0).wait_until(publish_start + timedelta(hours=5))
    assert sleeps == []


def test_warmup_is_simulated_but_not_published() -> None:
    config = tiny_config()
    config = config.with_overrides(
        start_time=datetime(2026, 1, 5, 18, 0, tzinfo=UTC),
        warmup_minutes=60,
        duration_hours=4.0,
    )
    config = modify_section(config, "population", existing_players=40)
    sink = MemorySink()
    world = run_simulation(config, sink, speed=0.0)
    events = [record.event for record in sink.records]

    assert events
    assert world.events_suppressed > 0
    assert all(event.event_time >= config.start_time for event in events)
    assert validate_session_events(events) == []
