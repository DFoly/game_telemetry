"""Schemas, locations, and naming rules for the Silver layer."""

from __future__ import annotations

from dataclasses import dataclass
from types import MappingProxyType

from pyspark.sql.types import (
    BinaryType,
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from spark.schemas.schemas import ENVELOPE_FIELDS, PAYLOAD_SCHEMAS
from spark.streaming.bronze_model import (
    BRONZE_TOPICS,
    DEFAULT_CHECKPOINT_ROOT,
    DLQ_KAFKA_TOPIC,
)

SILVER_TOPICS = BRONZE_TOPICS
DEFAULT_BRONZE_ROOT = "s3a://bronze"
DEFAULT_SILVER_ROOT = "s3a://silver"
VALIDATOR_VERSION = "1"
DEFAULT_WATERMARK_DELAY = "2 hours"
SILVER_STREAM_ID_FILE = "_silver_stream_id"


def _nullable(name: str, data_type: object) -> StructField:
    return StructField(name, data_type, nullable=True)


LINEAGE_FIELDS = [
    StructField("source_topic", StringType(), nullable=False),
    StructField("source_partition", IntegerType(), nullable=False),
    StructField("source_offset", LongType(), nullable=False),
    _nullable("kafka_timestamp", TimestampType()),
    StructField("processed_at", TimestampType(), nullable=False),
]


def _silver_schema(topic: str, *, include_lineage: bool) -> StructType:
    payload = PAYLOAD_SCHEMAS[topic]
    fields = [
        *ENVELOPE_FIELDS,
        *payload.fields,
    ]
    if include_lineage:
        fields.extend(LINEAGE_FIELDS)
        fields.append(StructField("dt", DateType(), nullable=False))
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
        topic: tuple(field.name for field in schema.fields)
        for topic, schema in SILVER_TYPED_SCHEMAS.items()
    }
)
ENVELOPE_COLUMNS = tuple(field.name for field in ENVELOPE_FIELDS)
PAYLOAD_COLUMNS = MappingProxyType(
    {
        topic: tuple(field.name for field in schema.fields)
        for topic, schema in PAYLOAD_SCHEMAS.items()
    }
)
SILVER_COLUMNS = MappingProxyType(
    {
        topic: tuple(field.name for field in schema.fields)
        for topic, schema in SILVER_SCHEMAS.items()
    }
)

QUARANTINE_SCHEMA = StructType(
    [
        _nullable("value", BinaryType()),
        _nullable("key", BinaryType()),
        StructField("source_topic", StringType(), nullable=False),
        StructField("source_partition", IntegerType(), nullable=False),
        StructField("source_offset", LongType(), nullable=False),
        _nullable("kafka_timestamp", TimestampType()),
        _nullable("kafka_timestamp_type", IntegerType()),
        _nullable("ingested_at", TimestampType()),
        _nullable("event_id", StringType()),
        _nullable("event_type", StringType()),
        _nullable("schema_version", IntegerType()),
        _nullable("event_time", TimestampType()),
        _nullable("ingest_time", TimestampType()),
        StructField("failed_stage", StringType(), nullable=False),
        StructField("error_reason", StringType(), nullable=False),
        _nullable("error_field", StringType()),
        StructField("error_message", StringType(), nullable=False),
        StructField("validator_version", StringType(), nullable=False),
        StructField("failed_at", TimestampType(), nullable=False),
    ]
)
QUARANTINE_COLUMNS = tuple(field.name for field in QUARANTINE_SCHEMA.fields)


def _sql_type(data_type: object) -> str:
    if isinstance(data_type, StringType):
        return "STRING"
    if isinstance(data_type, TimestampType):
        return "TIMESTAMP"
    if isinstance(data_type, DateType):
        return "DATE"
    if isinstance(data_type, IntegerType):
        return "INT"
    if isinstance(data_type, LongType):
        return "BIGINT"
    if isinstance(data_type, DoubleType):
        return "DOUBLE"
    if isinstance(data_type, BooleanType):
        return "BOOLEAN"
    if isinstance(data_type, BinaryType):
        return "BINARY"
    raise TypeError(f"unsupported Spark type for DDL: {data_type!r}")


def _ddl(schema: StructType) -> str:
    return ",\n    ".join(
        f"`{field.name}` {_sql_type(field.dataType)}" for field in schema.fields
    )


SILVER_DDL = MappingProxyType(
    {topic: _ddl(schema) for topic, schema in SILVER_SCHEMAS.items()}
)
QUARANTINE_DDL = _ddl(QUARANTINE_SCHEMA)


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
