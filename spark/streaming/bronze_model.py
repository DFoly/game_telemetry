"""Schemas, locations, and naming rules for the Bronze ingestion layer."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql.types import (
    BinaryType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from generators.contracts import (
    GAMEPLAY_TOPIC,
    MATCH_TOPIC,
    PURCHASES_TOPIC,
    REPORTS_TOPIC,
    SERVER_METRICS_TOPIC,
    SESSION_TOPIC,
)

BRONZE_TOPICS = (
    SESSION_TOPIC,
    MATCH_TOPIC,
    GAMEPLAY_TOPIC,
    PURCHASES_TOPIC,
    REPORTS_TOPIC,
    SERVER_METRICS_TOPIC,
)
DLQ_KAFKA_TOPIC = "dlq"
DEFAULT_BRONZE_ROOT = "s3a://bronze"
DEFAULT_CHECKPOINT_ROOT = "s3a://checkpoints"


def _nullable(name: str, data_type: object) -> StructField:
    return StructField(name, data_type, nullable=True)


BRONZE_SCHEMA = StructType(
    [
        _nullable("value", BinaryType()),
        _nullable("key", BinaryType()),
        StructField("topic", StringType(), nullable=False),
        StructField("partition", IntegerType(), nullable=False),
        StructField("offset", LongType(), nullable=False),
        _nullable("kafka_timestamp", TimestampType()),
        _nullable("kafka_timestamp_type", IntegerType()),
        StructField("ingested_at", TimestampType(), nullable=False),
    ]
)

DLQ_SCHEMA = StructType(
    list(BRONZE_SCHEMA.fields)
    + [
        StructField("error_reason", StringType(), nullable=False),
        _nullable("error_field", StringType()),
        StructField("error_message", StringType(), nullable=False),
        StructField("parser_version", StringType(), nullable=False),
    ]
)

BRONZE_COLUMNS = tuple(field.name for field in BRONZE_SCHEMA.fields)
DLQ_COLUMNS = tuple(field.name for field in DLQ_SCHEMA.fields)

BRONZE_DDL = """
    `value` BINARY,
    `key` BINARY,
    `topic` STRING,
    `partition` INT,
    `offset` BIGINT,
    `kafka_timestamp` TIMESTAMP,
    `kafka_timestamp_type` INT,
    `ingested_at` TIMESTAMP
"""

DLQ_DDL = BRONZE_DDL.rstrip().rstrip(",") + """,
    `error_reason` STRING,
    `error_field` STRING,
    `error_message` STRING,
    `parser_version` STRING
"""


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
