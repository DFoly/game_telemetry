"""Recoverable Kafka-to-Bronze ingestion with strict parsing and a DLQ."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Sequence

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from spark.schemas import (
    PARSER_VERSION,
    ParseFailure,
    ParseReason,
    normalize_raw,
    parse_record,
)
from spark.streaming.bronze_model import (
    BRONZE_COLUMNS,
    BRONZE_SCHEMA,
    BRONZE_TOPICS,
    DEFAULT_BRONZE_ROOT,
    DEFAULT_CHECKPOINT_ROOT,
    DLQ_KAFKA_TOPIC,
    DLQ_SCHEMA,
    StreamPaths,
    stream_paths,
)
from spark.utils.checkpoints import load_or_create_stream_id
from spark.utils.delta import (
    DeltaTableSpec,
    append_idempotent,
    ensure_delta_table,
    transaction_app_id,
)
from spark.utils.kafka import (
    kafka_dlq_records,
    kafka_timestamp_column,
    read_kafka_stream,
    write_kafka_records,
)
from spark.utils.session import build_spark_session
from spark.utils.streaming import (
    add_stream_arguments,
    finalize_stream_arguments,
    managed_streaming_queries,
    start_foreach_batch_query,
    stream_app_suffix,
    wait_for_queries,
)

_PARSE_ERROR_SCHEMA = StructType(
    [
        StructField("reason", StringType(), nullable=False),
        StructField("message", StringType(), nullable=False),
        StructField("field", StringType(), nullable=True),
    ]
)
_STREAM_ID_FILE = "_bronze_stream_id"


@dataclass(frozen=True, slots=True)
class TopicTarget:
    topic: str
    paths: StreamPaths
    bronze_txn_app_id: str
    dlq_txn_app_id: str


def parse_failure_for_udf(
    topic: str, raw: bytes | bytearray | memoryview | str | None
) -> tuple[str, str, str | None] | None:
    """Return DLQ details for a failed parse, or ``None`` for a valid record."""

    raw = normalize_raw(raw)
    if raw is None:
        return (
            ParseReason.INVALID_JSON.value,
            "record is not valid JSON",
            None,
        )

    result = parse_record(topic, raw)
    if not isinstance(result, ParseFailure):
        return None
    return (result.reason.value, result.message, result.field)


def _parser_udf(topic: str):
    return F.udf(
        lambda value: parse_failure_for_udf(topic, value),
        _PARSE_ERROR_SCHEMA,
    )


def classify_batch(
    batch_df: DataFrame,
    topic: str,
    *,
    ingested_at: datetime | None = None,
) -> DataFrame:
    """Add the parse result and processing timestamp to one Kafka batch."""

    if ingested_at is None:
        ingested_at = datetime.now(UTC)
    source = batch_df.select(
        F.col("value"),
        F.col("key"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("timestampType").alias("kafka_timestamp_type"),
    ).withColumn("ingested_at", F.lit(ingested_at))
    return source.withColumn(
        "_parse_error", _parser_udf(topic)(F.col("value"))
    )


def accepted_records(classified: DataFrame) -> DataFrame:
    return classified.filter(F.col("_parse_error").isNull()).select(
        *BRONZE_COLUMNS
    )


def failed_records(classified: DataFrame) -> DataFrame:
    return classified.filter(F.col("_parse_error").isNotNull()).select(
        *BRONZE_COLUMNS,
        F.col("_parse_error.reason").alias("error_reason"),
        F.col("_parse_error.field").alias("error_field"),
        F.col("_parse_error.message").alias("error_message"),
        F.lit(PARSER_VERSION).alias("parser_version"),
    )


def dlq_kafka_records(failures: DataFrame) -> DataFrame:
    """Build Kafka sink rows while retaining the original key and value bytes."""

    return kafka_dlq_records(
        failures,
        {
            "source_topic": F.col("topic"),
            "source_partition": F.col("partition"),
            "source_offset": F.col("offset"),
            "source_timestamp": kafka_timestamp_column(
                F.col("kafka_timestamp")
            ),
            "source_timestamp_type": F.col("kafka_timestamp_type"),
            "error_reason": F.col("error_reason"),
            "error_field": F.col("error_field"),
            "error_message": F.col("error_message"),
            "parser_version": F.col("parser_version"),
            "failed_at": kafka_timestamp_column(F.col("ingested_at")),
        },
    )


def _publish_dlq_kafka(
    failures: DataFrame, *, bootstrap_servers: str, dlq_topic: str
) -> None:
    write_kafka_records(
        dlq_kafka_records(failures),
        bootstrap_servers=bootstrap_servers,
        topic=dlq_topic,
    )


def process_batch(
    batch_df: DataFrame,
    batch_id: int,
    *,
    target: TopicTarget,
    bootstrap_servers: str,
    dlq_topic: str = DLQ_KAFKA_TOPIC,
) -> None:
    """Route one micro-batch, publishing only after both Delta writes succeed."""

    classified = classify_batch(batch_df, target.topic)
    classified = classified.persist(StorageLevel.MEMORY_AND_DISK)

    try:
        accepted = accepted_records(classified)
        failures = failed_records(classified)

        if not accepted.isEmpty():
            append_idempotent(
                accepted,
                target.paths.bronze,
                app_id=target.bronze_txn_app_id,
                batch_id=batch_id,
            )

        if not failures.isEmpty():
            # Delta is the accounting ledger. Publishing to Kafka last means a
            # failed publish is retried; an already-published retry can duplicate
            # a Kafka DLQ message, but never a Delta row.
            append_idempotent(
                failures,
                target.paths.dlq,
                app_id=target.dlq_txn_app_id,
                batch_id=batch_id,
            )
            _publish_dlq_kafka(
                failures,
                bootstrap_servers=bootstrap_servers,
                dlq_topic=dlq_topic,
            )
    finally:
        classified.unpersist()


def ensure_tables(spark: SparkSession, targets: Sequence[TopicTarget]) -> None:
    """Create or validate every Bronze and DLQ table before streaming starts."""

    for target in targets:
        ensure_delta_table(
            spark,
            DeltaTableSpec(
                target.paths.bronze,
                BRONZE_SCHEMA,
            ),
        )
        ensure_delta_table(
            spark,
            DeltaTableSpec(
                target.paths.dlq,
                DLQ_SCHEMA,
            ),
        )


def _start_query(
    spark: SparkSession, target: TopicTarget, args: argparse.Namespace
):
    max_offsets = args.max_offsets_per_trigger or None
    source = read_kafka_stream(
        spark,
        topics=target.topic,
        bootstrap_servers=args.bootstrap_servers,
        max_offsets_per_trigger=max_offsets,
    )

    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        process_batch(
            batch_df,
            batch_id,
            target=target,
            bootstrap_servers=args.bootstrap_servers,
            dlq_topic=args.dlq_topic,
        )

    return start_foreach_batch_query(
        source,
        write_batch,
        checkpoint_location=target.paths.checkpoint,
        query_name=f"bronze-{target.topic}",
        once=args.once,
        trigger_interval=args.trigger_interval,
    )


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Ingest Kafka topics into raw, append-only Bronze Delta tables. "
            "With no --topic, all six event topics run as independent queries."
        )
    )
    add_stream_arguments(
        parser,
        topics=BRONZE_TOPICS,
        dlq_topic=DLQ_KAFKA_TOPIC,
        topic_help="Topic to ingest; may be repeated. Defaults to all topics.",
    )
    parser.add_argument("--bronze-root", default=DEFAULT_BRONZE_ROOT)
    parser.add_argument("--checkpoint-root", default=DEFAULT_CHECKPOINT_ROOT)
    parser.add_argument(
        "--max-offsets-per-trigger",
        type=int,
        default=10_000,
        help="Bound each micro-batch; zero removes the limit.",
    )
    args = finalize_stream_arguments(
        parser, parser.parse_args(argv), topics=BRONZE_TOPICS
    )
    if args.max_offsets_per_trigger < 0:
        parser.error("--max-offsets-per-trigger must be zero or greater")
    return args


def run(args: argparse.Namespace) -> None:
    suffix = stream_app_suffix(args.topics, BRONZE_TOPICS)
    spark = build_spark_session(f"bronze-ingestion-{suffix}")
    with managed_streaming_queries(spark) as queries:
        targets = []
        for topic in args.topics:
            paths = stream_paths(
                topic,
                bronze_root=args.bronze_root,
                checkpoint_root=args.checkpoint_root,
            )
            stream_id = load_or_create_stream_id(
                spark,
                paths.checkpoint,
                identity_file=_STREAM_ID_FILE,
            )
            targets.append(
                TopicTarget(
                    topic=topic,
                    paths=paths,
                    bronze_txn_app_id=transaction_app_id(
                        "bronze", stream_id, topic
                    ),
                    dlq_txn_app_id=transaction_app_id(
                        "dlq", stream_id, topic
                    ),
                )
            )

        ensure_tables(spark, targets)
        for target in targets:
            queries.append(_start_query(spark, target, args))
            print(
                f"Started bronze-{target.topic}: "
                f"checkpoint={target.paths.checkpoint}",
                flush=True,
            )

        wait_for_queries(queries, expect_completion=args.once)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        run(args)
    except KeyboardInterrupt:
        return 130
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
