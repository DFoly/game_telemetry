"""Strict parsing tests against samples produced by the generator contracts."""

from __future__ import annotations

import json

from generators.contracts import GAMEPLAY_TOPIC, SESSION_TOPIC, SERVER_METRICS_TOPIC
from generators.noise import DeliveryPolicy
from generators.runner import run_simulation
from generators.sinks import MemorySink
from generators.tests.helpers import modify_section, tiny_config
from spark.schemas import (
    ParseFailure,
    ParseReason,
    ParseSuccess,
    parse_record,
    schema_for_topic,
)
from spark.tests.samples import all_samples, sample_for


def test_every_generator_event_parses_to_the_schema_shape() -> None:
    samples = all_samples()
    assert len(samples) == 16

    for sample in samples:
        result = parse_record(sample.topic, sample.raw)

        assert isinstance(result, ParseSuccess), (sample.topic, sample.event_type, result)
        assert result.row == sample.event.model_dump(mode="python")

        schema_fields = schema_for_topic(sample.topic).fieldNames()
        assert list(result.row) == schema_fields
        payload_fields = set(result.row["payload"])
        allowed_payload_fields = set(
            schema_for_topic(sample.topic).fields[-1].dataType.fieldNames()
        )
        assert payload_fields <= allowed_payload_fields


def test_real_generator_noise_routes_every_record_to_success_or_failure() -> None:
    config = tiny_config()
    config = modify_section(config, "population", existing_players=20)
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
        late_flush_probability=0.2,
        clock_skew_probability=0.2,
        clock_skew_max_ms=1000,
        malformed_probability=0.05,
        schema_change_probability=0.05,
    )
    sink = MemorySink()
    run_simulation(config, sink, speed=0.0)
    records = sink.records

    assert records
    assert {record.noise_kind for record in records} == {
        "normal",
        "malformed",
        "schema_changed",
    }
    for record in records:
        result = parse_record(record.topic, record.wire_value)
        if record.noise_kind == "normal":
            assert isinstance(result, ParseSuccess)
        elif record.noise_kind == "malformed":
            assert isinstance(result, ParseFailure)
            assert result.reason is ParseReason.INVALID_JSON
        else:
            assert isinstance(result, ParseFailure)
            assert result.reason is ParseReason.UNSUPPORTED_SCHEMA_VERSION


def test_duplicates_produce_the_same_row() -> None:
    sample = sample_for(SESSION_TOPIC, "heartbeat")

    first = parse_record(sample.topic, sample.raw)
    second = parse_record(sample.topic, sample.raw)

    assert first == second
    assert isinstance(first, ParseSuccess)


def test_malformed_noise_fails_and_preserves_raw_bytes() -> None:
    sample = sample_for(SESSION_TOPIC, "heartbeat")
    policy = DeliveryPolicy(
        seed=1,
        min_delay_ms=0,
        max_delay_ms=0,
        malformed_probability=1.0,
    )
    raw, kind = policy.corrupt(sample.event.event_id, sample.raw)
    assert kind == "malformed"
    assert raw is not None

    result = parse_record(sample.topic, raw)

    assert result == ParseFailure(
        raw=raw,
        reason=ParseReason.INVALID_JSON,
        message="record is not valid JSON",
    )
    assert result.raw is raw


def test_generator_schema_change_noise_is_rejected_as_unsupported_version() -> None:
    sample = sample_for(SESSION_TOPIC, "heartbeat")
    policy = DeliveryPolicy(
        seed=1,
        min_delay_ms=0,
        max_delay_ms=0,
        schema_change_probability=1.0,
    )
    raw, kind = policy.corrupt(sample.event.event_id, sample.raw)
    assert kind == "schema_changed"
    assert raw is not None

    result = parse_record(sample.topic, raw)

    assert isinstance(result, ParseFailure)
    assert result.reason is ParseReason.UNSUPPORTED_SCHEMA_VERSION
    assert result.field == "schema_version"


def test_new_field_is_rejected_at_the_current_schema_version() -> None:
    sample = sample_for(SESSION_TOPIC, "heartbeat")
    data = json.loads(sample.raw)
    data["payload"]["new_field"] = "unexpected"
    raw = json.dumps(data).encode("utf-8")

    result = parse_record(sample.topic, raw)

    assert isinstance(result, ParseFailure)
    assert result.reason is ParseReason.UNEXPECTED_FIELD
    assert result.field == "payload.new_field"


def test_missing_field_is_reported_with_its_path() -> None:
    sample = sample_for(SESSION_TOPIC, "heartbeat")
    data = json.loads(sample.raw)
    del data["payload"]["device_id"]

    result = parse_record(sample.topic, json.dumps(data))

    assert isinstance(result, ParseFailure)
    assert result.reason is ParseReason.MISSING_FIELD
    assert result.field == "payload.device_id"


def test_range_violation_is_reported_with_its_path() -> None:
    sample = sample_for(GAMEPLAY_TOPIC, "score")
    data = json.loads(sample.raw)
    data["payload"]["points"] = -1

    result = parse_record(sample.topic, json.dumps(data))

    assert isinstance(result, ParseFailure)
    assert result.reason is ParseReason.INVALID_VALUE
    assert result.field == "payload.points"


def test_cross_field_validation_is_enforced() -> None:
    sample = sample_for(GAMEPLAY_TOPIC, "kill")
    data = json.loads(sample.raw)
    data["payload"]["shots_hit"] = 10
    data["payload"]["shots_fired"] = 5

    result = parse_record(sample.topic, json.dumps(data))

    assert isinstance(result, ParseFailure)
    assert result.reason is ParseReason.INVALID_VALUE
    assert "shots_hit" in result.message


def test_invalid_json_utf8_and_non_object_are_failures() -> None:
    raw_utf8 = b"\xff\xfe"
    raw_list = b"[]"

    utf8 = parse_record(SESSION_TOPIC, raw_utf8)
    array = parse_record(SESSION_TOPIC, raw_list)

    assert isinstance(utf8, ParseFailure)
    assert utf8.reason is ParseReason.INVALID_JSON
    assert utf8.raw is raw_utf8
    assert isinstance(array, ParseFailure)
    assert array.reason is ParseReason.INVALID_JSON


def test_unknown_topic_event_type_and_version_are_distinct_failures() -> None:
    sample = sample_for(SESSION_TOPIC, "heartbeat")
    wrong_type = json.loads(sample.raw)
    wrong_type["event_type"] = "teleport"
    wrong_version = json.loads(sample.raw)
    wrong_version["schema_version"] = 2

    unknown_topic = parse_record("other", sample.raw)
    unknown_type = parse_record(SESSION_TOPIC, json.dumps(wrong_type))
    unknown_version = parse_record(SESSION_TOPIC, json.dumps(wrong_version))

    assert isinstance(unknown_topic, ParseFailure)
    assert unknown_topic.reason is ParseReason.UNKNOWN_TOPIC
    assert isinstance(unknown_type, ParseFailure)
    assert unknown_type.reason is ParseReason.UNKNOWN_EVENT_TYPE
    assert isinstance(unknown_version, ParseFailure)
    assert unknown_version.reason is ParseReason.UNSUPPORTED_SCHEMA_VERSION


def test_contract_defaults_are_materialised_in_the_parsed_row() -> None:
    sample = sample_for(SERVER_METRICS_TOPIC, "snapshot")
    data = json.loads(sample.raw)
    del data["payload"]["degraded"]

    result = parse_record(SERVER_METRICS_TOPIC, json.dumps(data))

    assert isinstance(result, ParseSuccess)
    assert result.row["payload"]["degraded"] is False
