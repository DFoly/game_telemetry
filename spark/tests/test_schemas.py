"""The Spark schemas stay aligned with the generator contracts."""

from __future__ import annotations

from datetime import datetime

import pytest
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    TimestampType,
)

from generators.contracts import (
    GAMEPLAY_TOPIC,
    MATCH_TOPIC,
    PURCHASES_TOPIC,
    REPORTS_TOPIC,
    SERVER_METRICS_TOPIC,
    SESSION_TOPIC,
    SOURCE_TOPICS,
    TOPIC_EVENT_CLASSES,
)
from spark.schemas import PAYLOAD_SCHEMAS, TOPIC_SCHEMAS, schema_for_topic
from spark.tests.samples import EVENT_CLASSES

EXPECTED_TOPICS = {
    SESSION_TOPIC,
    MATCH_TOPIC,
    GAMEPLAY_TOPIC,
    PURCHASES_TOPIC,
    REPORTS_TOPIC,
    SERVER_METRICS_TOPIC,
}


def test_registry_covers_every_event_topic() -> None:
    assert set(TOPIC_SCHEMAS) == EXPECTED_TOPICS
    assert set(PAYLOAD_SCHEMAS) == EXPECTED_TOPICS
    for topic in EXPECTED_TOPICS:
        assert schema_for_topic(topic) is TOPIC_SCHEMAS[topic]


def test_topic_registry_is_shared_across_contracts_and_schemas() -> None:
    assert tuple(TOPIC_EVENT_CLASSES) == SOURCE_TOPICS
    assert set(TOPIC_EVENT_CLASSES) == set(PAYLOAD_SCHEMAS)


def test_unknown_topic_raises_clear_error() -> None:
    with pytest.raises(ValueError, match="unknown topic"):
        schema_for_topic("not_a_topic")


def test_envelope_fields_are_shared_and_non_nullable() -> None:
    expected = {
        "event_id": StringType,
        "event_type": StringType,
        "event_time": TimestampType,
        "ingest_time": TimestampType,
        "schema_version": IntegerType,
        "producer_id": StringType,
    }
    for schema in TOPIC_SCHEMAS.values():
        envelope = {field.name: field for field in schema.fields[:-1]}
        assert set(envelope) == set(expected)
        for name, field in envelope.items():
            assert isinstance(field.dataType, expected[name])
            assert field.nullable is False
        payload = schema.fields[-1]
        assert payload.name == "payload"
        assert payload.nullable is False


def test_payload_columns_mirror_pydantic_fields_and_types() -> None:
    for topic, classes in EVENT_CLASSES.items():
        payload_schema = PAYLOAD_SCHEMAS[topic]
        schema_fields = {field.name: field for field in payload_schema.fields}
        models = [event_class.model_fields["payload"].annotation for event_class in classes.values()]
        all_model_fields = {
            name: field
            for model in models
            for name, field in model.model_fields.items()
        }

        assert set(schema_fields) == set(all_model_fields)
        for name, model_field in all_model_fields.items():
            schema_field = schema_fields[name]
            assert _spark_type(model_field.annotation) is type(schema_field.dataType), (
                f"{topic}.{name}"
            )

            present_in_every_variant = all(
                name in model.model_fields for model in models
            )
            assert schema_field.nullable is (not present_in_every_variant), (
                f"{topic}.{name} nullability does not match the event variants"
            )


def _spark_type(annotation: object) -> type:
    if annotation is str:
        return StringType
    if annotation is int:
        return LongType
    if annotation is float:
        return DoubleType
    if annotation is bool:
        return BooleanType
    if annotation is datetime:
        return TimestampType
    raise AssertionError(f"unmapped contract type: {annotation!r}")
