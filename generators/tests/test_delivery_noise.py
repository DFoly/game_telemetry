"""Delivery noise: late flushes, duplicates, skew and wire corruption."""

from __future__ import annotations

import json
from datetime import timedelta

from generators.config import ScenarioConfig
from generators.contracts import SESSION_TOPIC, parse_event
from generators.runner import run_simulation
from generators.sinks import FileSink, MemorySink
from generators.tests.helpers import modify_section, tiny_config
from generators.validation import (
    delivery_noise_summary,
    validate_delivery_noise,
    validate_session_events,
)


def _noisy_config() -> ScenarioConfig:
    config = tiny_config()
    config = modify_section(config, "population", existing_players=40)
    config = modify_section(
        config,
        "session",
        heartbeat_interval_seconds=600,
        heartbeat_jitter_seconds=1,
    )
    config = modify_section(
        config,
        "delivery",
        min_ingest_delay_ms=1,
        max_ingest_delay_ms=20,
        duplicate_probability=0.25,
        duplicate_delay_min_ms=100,
        duplicate_delay_max_ms=500,
        late_flush_probability=0.2,
        late_flush_min_seconds=300,
        late_flush_max_seconds=600,
        clock_skew_probability=0.2,
        clock_skew_max_ms=1000,
        malformed_probability=0.05,
        schema_change_probability=0.05,
    )
    return config


def test_delivery_noise_categories_and_validation() -> None:
    config = _noisy_config()
    sink = MemorySink()
    world = run_simulation(config, sink, speed=0.0)
    records = sink.records

    assert records
    summary = delivery_noise_summary(records, config)
    assert summary.normal > 0
    assert summary.duplicates > 0
    assert summary.malformed > 0
    assert summary.schema_changed > 0
    assert summary.late > 0
    assert world.events_duplicated > 0
    assert world.events_corrupted > 0
    assert world.events_late > 0
    assert validate_delivery_noise(records, config) == []

    assert any(
        record.noise_kind == "malformed"
        and record.value is not None
        and not _parses_json(record.value)
        for record in records
    )
    assert any(
        record.noise_kind == "schema_changed"
        and json.loads(record.wire_value)["schema_version"] != config.schema_version
        for record in records
    )
    assert any(
        (record.event.ingest_time - record.event.event_time)
        >= timedelta(seconds=config.delivery.late_flush_min_seconds)
        for record in records
    )

    duplicate_groups: dict[str, list[object]] = {}
    for record in records:
        duplicate_groups.setdefault(record.event.event_id, []).append(record)
    duplicated = [
        group for group in duplicate_groups.values() if len(group) > 1
    ]
    assert duplicated
    for group in duplicated:
        original = next(record for record in group if not record.duplicate)
        for duplicate in group:
            if duplicate is original:
                continue
            assert duplicate.duplicate
            assert duplicate.topic == original.topic
            assert duplicate.key == original.key
            assert duplicate.wire_value == original.wire_value

    events = [record.event for record in records]
    assert validate_session_events(events, allow_duplicates=False)
    assert validate_session_events(events, allow_duplicates=True) == []

    noisy_wire = [parse_event(record.topic, record.wire_value) for record in records if record.noise_kind == "normal"]
    assert noisy_wire


def test_noise_is_deterministic_including_wire_values() -> None:
    config = _noisy_config()
    first = MemorySink()
    run_simulation(config, first, speed=0.0)
    second = MemorySink()
    run_simulation(config, second, speed=0.0)

    def wire(sink: MemorySink) -> list[tuple[object, ...]]:
        return [
            (
                record.topic,
                record.key,
                record.event.event_id,
                record.noise_kind,
                record.duplicate,
                record.wire_value,
            )
            for record in sink.records
        ]

    assert wire(first) == wire(second)


def test_quiet_config_emits_no_noise() -> None:
    config = tiny_config()
    config = modify_section(config, "population", existing_players=20)
    config = modify_section(config, "session", heartbeat_interval_seconds=600)
    sink = MemorySink()
    run_simulation(config, sink, speed=0.0)

    assert sink.records
    assert all(record.noise_kind == "normal" and not record.duplicate for record in sink.records)
    summary = delivery_noise_summary(sink.records, config)
    assert summary.duplicates == 0
    assert summary.malformed == 0
    assert summary.schema_changed == 0
    assert summary.late == 0


def test_file_sink_persists_noisy_wire_values(tmp_path) -> None:
    config = _noisy_config()
    config = modify_section(config, "population", existing_players=20)
    sink = FileSink(tmp_path, run_id="noise-test")
    run_simulation(config, sink, speed=0.0)

    files = sorted(tmp_path.glob(f"topic={SESSION_TOPIC}/dt=*/part-noise-test.jsonl"))
    assert files
    lines = [line for path in files for line in path.read_text(encoding="utf-8").splitlines()]
    assert len(lines) == sink.published
    assert any(not _parses_json(line) for line in lines)
    schema_changed = [
        json.loads(line)
        for line in lines
        if _parses_json(line)
        and json.loads(line).get("schema_version") != config.schema_version
    ]
    assert schema_changed


def _parses_json(raw: bytes | str) -> bool:
    try:
        json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        return False
    return True
