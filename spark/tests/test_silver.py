"""Contract-level tests for Silver schemas, validation and classification."""

from __future__ import annotations

import json
from datetime import timedelta

import pytest
from pyspark.sql.types import DateType

from generators.contracts import (
    SERVER_METRICS_TOPIC,
    SESSION_TOPIC,
    serialize_event,
)
from spark.schemas import ParseReason
from spark.streaming.silver import (
    ERROR_COLUMNS,
    SilverReason,
    SilverStage,
    classify_record,
    parse_duration_seconds,
)
from spark.streaming.silver_model import (
    ENVELOPE_COLUMNS,
    PAYLOAD_COLUMNS,
    QUARANTINE_COLUMNS,
    QUARANTINE_DDL,
    QUARANTINE_SCHEMA,
    SILVER_COLUMNS,
    SILVER_DDL,
    SILVER_SCHEMAS,
    SILVER_TOPICS,
    SILVER_TYPED_COLUMNS,
    silver_paths,
)
from spark.tests.samples import BASE_TIME, all_samples, sample_for


def _classified(topic: str, raw: bytes | None) -> dict[str, object]:
    values = classify_record(topic, raw)
    return dict(zip(SILVER_TYPED_COLUMNS[topic] + ERROR_COLUMNS, values, strict=True))


def test_duration_parser_accepts_human_units_and_seconds() -> None:
    assert parse_duration_seconds("2 hours") == 7200
    assert parse_duration_seconds("30m") == 1800
    assert parse_duration_seconds("45 seconds") == 45
    assert parse_duration_seconds("10") == 10
    assert parse_duration_seconds("1.5h") == 5400


def test_duration_parser_rejects_invalid_values() -> None:
    with pytest.raises(ValueError, match="invalid duration"):
        parse_duration_seconds("next Tuesday")


def test_every_generator_sample_classifies_as_accepted() -> None:
    for sample in all_samples():
        fields = _classified(sample.topic, sample.raw)
        assert fields["event_id"] == sample.event.event_id
        assert fields["event_type"] == sample.event.event_type
        assert fields["event_time"] == sample.event.event_time
        assert fields["ingest_time"] == sample.event.ingest_time
        for name in ERROR_COLUMNS:
            assert fields[name] is None, (sample.topic, sample.event_type, name)


def test_classifier_flattens_payload_fields() -> None:
    sample = sample_for(SESSION_TOPIC, "heartbeat")
    fields = _classified(SESSION_TOPIC, sample.raw)

    assert fields["player_id"] == "player-1"
    assert fields["session_id"] == "session-1"
    assert fields["heartbeat_seq"] == 3


def test_malformed_and_schema_changed_records_fail_at_parse_stage() -> None:
    malformed = _classified(SESSION_TOPIC, b'{"event_id":')
    assert malformed["error_stage"] == SilverStage.PARSE.value
    assert malformed["error_reason"] == ParseReason.INVALID_JSON.value
    assert malformed["event_id"] is None

    sample = sample_for(SESSION_TOPIC, "heartbeat")
    changed = json.loads(sample.raw)
    changed["schema_version"] = 2
    fields = _classified(
        SESSION_TOPIC, json.dumps(changed).encode("utf-8")
    )
    assert fields["error_stage"] == SilverStage.PARSE.value
    assert fields["error_reason"] == ParseReason.UNSUPPORTED_SCHEMA_VERSION.value
    assert fields["schema_version"] == 2
    assert fields["event_id"] == sample.event.event_id


def test_null_value_is_quarantined_as_invalid_json() -> None:
    fields = _classified(SESSION_TOPIC, None)

    assert fields["error_stage"] == SilverStage.PARSE.value
    assert fields["error_reason"] == ParseReason.INVALID_JSON.value


def test_ingest_before_event_fails_silver_validation() -> None:
    sample = sample_for(SESSION_TOPIC, "heartbeat")
    invalid = sample.event.model_copy(
        update={"ingest_time": BASE_TIME - timedelta(seconds=1)}
    )
    fields = _classified(SESSION_TOPIC, serialize_event(invalid))

    assert fields["error_stage"] == SilverStage.VALIDATION.value
    assert fields["error_reason"] == SilverReason.INGEST_BEFORE_EVENT.value
    assert fields["error_field"] == "ingest_time"
    assert fields["event_id"] == sample.event.event_id


def test_server_metric_rules_validate_capacity_and_occupancy() -> None:
    sample = sample_for(SERVER_METRICS_TOPIC, "snapshot")

    def fields_for(**updates: object) -> dict[str, object]:
        payload = sample.event.payload.model_copy(update=updates)
        event = sample.event.model_copy(update={"payload": payload})
        return _classified(SERVER_METRICS_TOPIC, serialize_event(event))

    capacity = fields_for(player_count=401)
    assert capacity["error_stage"] == SilverStage.VALIDATION.value
    assert capacity["error_reason"] == (
        SilverReason.PLAYER_COUNT_EXCEEDS_CAPACITY.value
    )
    assert capacity["error_field"] == "payload.player_count"

    occupancy = fields_for(player_count=0, active_matches=1)
    assert occupancy["error_reason"] == SilverReason.OCCUPANCY_DISAGREEMENT.value
    assert occupancy["error_field"] == "payload.active_matches"

    too_few = fields_for(player_count=10, active_matches=8)
    assert too_few["error_reason"] == (
        SilverReason.TOO_FEW_PLAYERS_FOR_ACTIVE_MATCHES.value
    )
    assert too_few["error_field"] == "payload.player_count"

    allowed = fields_for(player_count=120, active_matches=8)
    assert allowed["error_stage"] is None


def test_silver_paths_are_distinct_and_layered() -> None:
    paths = [silver_paths(topic) for topic in SILVER_TOPICS]
    locations = [
        location
        for path in paths
        for location in (
            path.bronze,
            path.silver,
            path.dlq,
            path.checkpoint,
        )
    ]

    assert len(locations) == len(set(locations))
    for topic, path in zip(SILVER_TOPICS, paths, strict=True):
        assert path.bronze == f"s3a://bronze/{topic}"
        assert path.silver == f"s3a://silver/{topic}"
        assert path.dlq == f"s3a://silver/_dlq/{topic}"
        assert path.checkpoint == f"s3a://checkpoints/silver/{topic}"


def test_silver_schema_is_flattened_lineage_and_partitioned_by_date() -> None:
    for topic in SILVER_TOPICS:
        schema = SILVER_SCHEMAS[topic]
        names = tuple(field.name for field in schema.fields)
        assert names == SILVER_COLUMNS[topic]
        assert names == (
            ENVELOPE_COLUMNS + PAYLOAD_COLUMNS[topic]
            + (
                "source_topic",
                "source_partition",
                "source_offset",
                "kafka_timestamp",
                "processed_at",
                "dt",
            )
        )
        assert "payload" not in names
        assert isinstance(schema["dt"].dataType, DateType)
        assert "`dt` DATE" in SILVER_DDL[topic]
        assert "`event_id` STRING" in SILVER_DDL[topic]


def test_quarantine_schema_retains_raw_source_and_failure_details() -> None:
    assert QUARANTINE_COLUMNS == (
        "value",
        "key",
        "source_topic",
        "source_partition",
        "source_offset",
        "kafka_timestamp",
        "kafka_timestamp_type",
        "ingested_at",
        "event_id",
        "event_type",
        "schema_version",
        "event_time",
        "ingest_time",
        "failed_stage",
        "error_reason",
        "error_field",
        "error_message",
        "validator_version",
        "failed_at",
    )
    assert tuple(field.name for field in QUARANTINE_SCHEMA.fields) == (
        QUARANTINE_COLUMNS
    )
    assert QUARANTINE_DDL.count("BINARY") == 2
    assert "`failed_stage` STRING" in QUARANTINE_DDL
    assert "`validator_version` STRING" in QUARANTINE_DDL
