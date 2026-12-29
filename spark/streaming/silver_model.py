"""Schemas, locations, and naming rules for the Silver layer."""

from __future__ import annotations

from dataclasses import dataclass
from types import MappingProxyType

from pyspark.sql.types import (
    BinaryType,
    DateType,
    IntegerType,
    LongType,
    StringType,
    StructType,
    TimestampType,
)

from spark.schemas.schemas import ENVELOPE_FIELDS, PAYLOAD_SCHEMAS
from spark.streaming.bronze_model import (
    BRONZE_TOPICS,
    DEFAULT_CHECKPOINT_ROOT,
    DLQ_KAFKA_TOPIC,
)
from spark.utils.schema import column_names, field, schema_ddl

SILVER_TOPICS = BRONZE_TOPICS
DEFAULT_BRONZE_ROOT = "s3a://bronze"
DEFAULT_SILVER_ROOT = "s3a://silver"
VALIDATOR_VERSION = "1"
DEFAULT_WATERMARK_DELAY = "2 hours"
SILVER_STREAM_ID_FILE = "_silver_stream_id"


LINEAGE_FIELDS = [
    field("source_topic", StringType()),
    field("source_partition", IntegerType()),
    field("source_offset", LongType()),
    field("kafka_timestamp", TimestampType(), nullable=True),
    field("processed_at", TimestampType()),
]


def _silver_schema(topic: str, *, include_lineage: bool) -> StructType:
    payload = PAYLOAD_SCHEMAS[topic]
    fields = [
        *ENVELOPE_FIELDS,
        *payload.fields,
    ]
    if include_lineage:
        fields.extend(LINEAGE_FIELDS)
        fields.append(field("dt", DateType()))
    return StructType(fields)


# Flattened envelope + payload columns returned by the Silver classifier.
SILVER_TYPED_SCHEMAS = MappingProxyType(
    {
        topic: _silver_schema(topic, include_lineage=False)
        for topic in SILVER_TOPICS
    }
)

SILVER_SCHEMAS = MappingProxyType(
    {
        topic: _silver_schema(topic, include_lineage=True)
        for topic in SILVER_TOPICS
    }
)

SILVER_TYPED_COLUMNS = MappingProxyType(
    {
        topic: column_names(schema)
        for topic, schema in SILVER_TYPED_SCHEMAS.items()
    }
)
ENVELOPE_COLUMNS = tuple(field.name for field in ENVELOPE_FIELDS)
PAYLOAD_COLUMNS = MappingProxyType(
    {
        topic: column_names(schema)
        for topic, schema in PAYLOAD_SCHEMAS.items()
    }
)
SILVER_COLUMNS = MappingProxyType(
    {
        topic: column_names(schema)
        for topic, schema in SILVER_SCHEMAS.items()
    }
)

QUARANTINE_SCHEMA = StructType(
    [
        field("value", BinaryType(), nullable=True),
        field("key", BinaryType(), nullable=True),
        field("source_topic", StringType()),
        field("source_partition", IntegerType()),
        field("source_offset", LongType()),
        field("kafka_timestamp", TimestampType(), nullable=True),
        field("kafka_timestamp_type", IntegerType(), nullable=True),
        field("ingested_at", TimestampType(), nullable=True),
        field("event_id", StringType(), nullable=True),
        field("event_type", StringType(), nullable=True),
        field("schema_version", IntegerType(), nullable=True),
        field("event_time", TimestampType(), nullable=True),
        field("ingest_time", TimestampType(), nullable=True),
        field("failed_stage", StringType()),
        field("error_reason", StringType()),
        field("error_field", StringType(), nullable=True),
        field("error_message", StringType()),
        field("validator_version", StringType()),
        field("failed_at", TimestampType()),
    ]
)
QUARANTINE_COLUMNS = column_names(QUARANTINE_SCHEMA)

SILVER_DDL = MappingProxyType(
    {topic: schema_ddl(schema) for topic, schema in SILVER_SCHEMAS.items()}
)
QUARANTINE_DDL = schema_ddl(QUARANTINE_SCHEMA)


@dataclass(frozen=True, slots=True)
class SilverPaths:
    """All storage locations owned by one topic's Silver streaming query."""

    bronze: str
    silver: str
    dlq: str
    checkpoint: str


def silver_paths(
    topic: str,
    *,
    bronze_root: str = DEFAULT_BRONZE_ROOT,
    silver_root: str = DEFAULT_SILVER_ROOT,
    checkpoint_root: str = DEFAULT_CHECKPOINT_ROOT,
) -> SilverPaths:
    bronze_root = bronze_root.rstrip("/")
    silver_root = silver_root.rstrip("/")
    checkpoint_root = checkpoint_root.rstrip("/")
    return SilverPaths(
        bronze=f"{bronze_root}/{topic}",
        silver=f"{silver_root}/{topic}",
        dlq=f"{silver_root}/_dlq/{topic}",
        checkpoint=f"{checkpoint_root}/silver/{topic}",
    )


__all__ = [
    "DEFAULT_BRONZE_ROOT",
    "DEFAULT_CHECKPOINT_ROOT",
    "DEFAULT_SILVER_ROOT",
    "DEFAULT_WATERMARK_DELAY",
    "DLQ_KAFKA_TOPIC",
    "ENVELOPE_COLUMNS",
    "LINEAGE_FIELDS",
    "PAYLOAD_COLUMNS",
    "QUARANTINE_COLUMNS",
    "QUARANTINE_DDL",
    "QUARANTINE_SCHEMA",
    "SILVER_COLUMNS",
    "SILVER_DDL",
    "SILVER_SCHEMAS",
    "SILVER_STREAM_ID_FILE",
    "SILVER_TOPICS",
    "SILVER_TYPED_COLUMNS",
    "SILVER_TYPED_SCHEMAS",
    "SilverPaths",
    "VALIDATOR_VERSION",
    "silver_paths",
]
