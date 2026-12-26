"""Contract-level tests for the Bronze routing and storage layout."""

from __future__ import annotations

from generators.contracts import SESSION_TOPIC
from spark.schemas import PARSER_VERSION, ParseReason
from spark.streaming.bronze import parse_failure_for_udf
from spark.streaming.bronze_model import (
    BRONZE_COLUMNS,
    BRONZE_DDL,
    BRONZE_SCHEMA,
    BRONZE_TOPICS,
    DLQ_COLUMNS,
    DLQ_DDL,
    DLQ_SCHEMA,
    stream_paths,
)
from spark.tests.samples import sample_for


def test_valid_record_is_not_routed_to_the_dlq() -> None:
    sample = sample_for(SESSION_TOPIC, "heartbeat")

    assert parse_failure_for_udf(sample.topic, sample.raw) is None


def test_malformed_record_has_an_invalid_json_reason() -> None:
    failure = parse_failure_for_udf(SESSION_TOPIC, b'{"event_id":')

    assert failure is not None
    assert failure[0] == ParseReason.INVALID_JSON.value
    assert failure[2] is None


def test_schema_changed_record_is_unsupported() -> None:
    sample = sample_for(SESSION_TOPIC, "heartbeat")
    raw = sample.event.model_dump_json().replace(
        '"schema_version":1', '"schema_version":2', 1
    )

    failure = parse_failure_for_udf(SESSION_TOPIC, raw)

    assert failure is not None
    assert failure[0] == ParseReason.UNSUPPORTED_SCHEMA_VERSION.value
    assert failure[2] == "schema_version"


def test_null_kafka_value_is_preserved_as_a_dlq_record() -> None:
    failure = parse_failure_for_udf(SESSION_TOPIC, None)

    assert failure == (
        ParseReason.INVALID_JSON.value,
        "record is not valid JSON",
        None,
    )


def test_every_topic_owns_three_distinct_locations() -> None:
    paths = [stream_paths(topic) for topic in BRONZE_TOPICS]
    locations = [
        location
        for path in paths
        for location in (path.bronze, path.dlq, path.checkpoint)
    ]

    assert len(locations) == len(set(locations))
    for topic, path in zip(BRONZE_TOPICS, paths, strict=True):
        assert path.bronze == f"s3a://bronze/{topic}"
        assert path.dlq == f"s3a://bronze/_dlq/{topic}"
        assert path.checkpoint == f"s3a://checkpoints/bronze/{topic}"


def test_dlq_schema_extends_bronze_with_parser_details() -> None:
    assert tuple(field.name for field in BRONZE_SCHEMA.fields) == BRONZE_COLUMNS
    assert tuple(field.name for field in DLQ_SCHEMA.fields) == DLQ_COLUMNS
    assert DLQ_COLUMNS[: len(BRONZE_COLUMNS)] == BRONZE_COLUMNS
    assert DLQ_COLUMNS[-4:] == (
        "error_reason",
        "error_field",
        "error_message",
        "parser_version",
    )
    assert PARSER_VERSION


def test_bronze_schema_keeps_raw_bytes_and_kafka_identity() -> None:
    assert BRONZE_COLUMNS == (
        "value",
        "key",
        "topic",
        "partition",
        "offset",
        "kafka_timestamp",
        "kafka_timestamp_type",
        "ingested_at",
    )
    assert BRONZE_DDL.count("BINARY") == 2
    assert DLQ_DDL.count("BINARY") == 2
