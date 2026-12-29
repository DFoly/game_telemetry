"""Schemas, locations, and naming rules for the Bronze ingestion layer."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql.types import (
    BinaryType,
    IntegerType,
    LongType,
    StringType,
    StructType,
    TimestampType,
)

from generators.contracts import SOURCE_TOPICS
from spark.utils.schema import column_names, field, schema_ddl

BRONZE_TOPICS = SOURCE_TOPICS
DLQ_KAFKA_TOPIC = "dlq"
DEFAULT_BRONZE_ROOT = "s3a://bronze"
DEFAULT_CHECKPOINT_ROOT = "s3a://checkpoints"


BRONZE_SCHEMA = StructType(
    [
        field("value", BinaryType(), nullable=True),
        field("key", BinaryType(), nullable=True),
        field("topic", StringType()),
        field("partition", IntegerType()),
        field("offset", LongType()),
        field("kafka_timestamp", TimestampType(), nullable=True),
        field("kafka_timestamp_type", IntegerType(), nullable=True),
        field("ingested_at", TimestampType()),
    ]
)

DLQ_SCHEMA = StructType(
    list(BRONZE_SCHEMA.fields)
    + [
        field("error_reason", StringType()),
        field("error_field", StringType(), nullable=True),
        field("error_message", StringType()),
        field("parser_version", StringType()),
    ]
)

BRONZE_COLUMNS = column_names(BRONZE_SCHEMA)
DLQ_COLUMNS = column_names(DLQ_SCHEMA)
BRONZE_DDL = schema_ddl(BRONZE_SCHEMA)
DLQ_DDL = schema_ddl(DLQ_SCHEMA)


@dataclass(frozen=True, slots=True)
class StreamPaths:
    """All storage locations owned by one topic's streaming query."""

    bronze: str
    dlq: str
    checkpoint: str


def stream_paths(
    topic: str,
    *,
    bronze_root: str = DEFAULT_BRONZE_ROOT,
    checkpoint_root: str = DEFAULT_CHECKPOINT_ROOT,
) -> StreamPaths:
    bronze_root = bronze_root.rstrip("/")
    checkpoint_root = checkpoint_root.rstrip("/")
    return StreamPaths(
        bronze=f"{bronze_root}/{topic}",
        dlq=f"{bronze_root}/_dlq/{topic}",
        checkpoint=f"{checkpoint_root}/bronze/{topic}",
    )
