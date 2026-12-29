"""Low-level Kafka streaming source and batch sink helpers."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.column import Column

KAFKA_TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"


def read_kafka_stream(
    spark: SparkSession,
    *,
    topics: str | Sequence[str],
    bootstrap_servers: str,
    starting_offsets: str = "earliest",
    max_offsets_per_trigger: int | None = None,
    fail_on_data_loss: bool = True,
) -> DataFrame:
    """Read one or more Kafka topics as a Structured Streaming source."""

    topic_list = [topics] if isinstance(topics, str) else list(topics)
    if not topic_list:
        raise ValueError("at least one Kafka topic is required")
    if max_offsets_per_trigger is not None and max_offsets_per_trigger < 0:
        raise ValueError("max_offsets_per_trigger must not be negative")

    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", ",".join(topic_list))
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", str(fail_on_data_loss).lower())
    )
    if max_offsets_per_trigger:
        reader = reader.option(
            "maxOffsetsPerTrigger", str(max_offsets_per_trigger)
        )
    return reader.load()


def kafka_timestamp_column(column: Column) -> Column:
    """Format a timestamp column for Kafka DLQ headers."""

    return F.date_format(column, KAFKA_TIMESTAMP_FORMAT)


def kafka_headers(fields: Mapping[str, Column]) -> Column:
    """Encode named string headers as the Kafka sink's header column."""

    return F.array(
        *[
            F.struct(
                F.lit(name).alias("key"),
                F.encode(
                    F.coalesce(value.cast("string"), F.lit("")), "utf-8"
                ).alias("value"),
            )
            for name, value in fields.items()
        ]
    )


def kafka_dlq_records(
    failures: DataFrame, headers: Mapping[str, Column]
) -> DataFrame:
    """Retain the original key/value bytes and encode DLQ metadata headers."""

    return failures.select(
        F.col("key"),
        F.col("value"),
        kafka_headers(headers).alias("headers"),
    )


def write_kafka_records(
    records: DataFrame, *, bootstrap_servers: str, topic: str
) -> None:
    """Write a batch with ``key``, ``value``, and optional ``headers`` columns."""

    (
        records.write.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("topic", topic)
        .save()
    )
