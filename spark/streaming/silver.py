"""Bronze-to-Silver validation, deduplication, late-data quarantine."""

from __future__ import annotations

import argparse
import json
import re
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from types import MappingProxyType
from typing import Any, Sequence

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from generators.contracts import SERVER_METRICS_TOPIC
from spark.schemas import ParseFailure, ParseSuccess, parse_record
from spark.streaming.silver_model import (
    DEFAULT_BRONZE_ROOT,
    DEFAULT_CHECKPOINT_ROOT,
    DEFAULT_SILVER_ROOT,
    DEFAULT_WATERMARK_DELAY,
    DLQ_KAFKA_TOPIC,
    ENVELOPE_COLUMNS,
    PAYLOAD_COLUMNS,
    QUARANTINE_COLUMNS,
    QUARANTINE_DDL,
    QUARANTINE_SCHEMA,
    SILVER_COLUMNS,
    SILVER_DDL,
    SILVER_SCHEMAS,
    SILVER_STREAM_ID_FILE,
    SILVER_TOPICS,
    SILVER_TYPED_COLUMNS,
    SILVER_TYPED_SCHEMAS,
    VALIDATOR_VERSION,
    SilverPaths,
    silver_paths,
)
from spark.utils.checkpoints import load_or_create_stream_id
from spark.utils.delta import (
    DeltaTableSpec,
    append_idempotent,
    ensure_delta_table,
    transaction_app_id,
)
from spark.utils.kafka import kafka_headers, write_kafka_records
from spark.utils.session import build_spark_session
from spark.utils.streaming import stop_queries, wait_for_queries

ERROR_COLUMNS = (
    "error_stage",
    "error_reason",
    "error_field",
    "error_message",
)
_TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"


class SilverStage(StrEnum):
    """Pipeline stage that rejected a Silver candidate."""

    PARSE = "parse"
    VALIDATION = "validation"
    LATE = "late"


class SilverReason(StrEnum):
    """Stable machine-readable reasons for Silver quarantine rows."""

    INGEST_BEFORE_EVENT = "ingest_before_event"
    LATE_EVENT_TIME = "late_event_time"
    PLAYER_COUNT_EXCEEDS_CAPACITY = "player_count_exceeds_capacity"
    OCCUPANCY_DISAGREEMENT = "occupancy_disagreement"
    TOO_FEW_PLAYERS_FOR_ACTIVE_MATCHES = (
        "too_few_players_for_active_matches"
    )


_DURATION_PATTERN = re.compile(
    r"^\s*(\d+(?:\.\d+)?)\s*"
    r"(milliseconds?|ms|seconds?|s|minutes?|m|hours?|h|days?|d)?\s*$",
    re.IGNORECASE,
)
_UNIT_SECONDS = {
    "millisecond": 0.001,
    "milliseconds": 0.001,
    "ms": 0.001,
    "second": 1.0,
    "seconds": 1.0,
    "s": 1.0,
    "minute": 60.0,
    "minutes": 60.0,
    "m": 60.0,
    "hour": 3600.0,
    "hours": 3600.0,
    "h": 3600.0,
    "day": 86400.0,
    "days": 86400.0,
    "d": 86400.0,
}


@dataclass(frozen=True, slots=True)
class TopicTarget:
    topic: str
    paths: SilverPaths
    quarantine_txn_app_id: str


def parse_duration_seconds(value: str) -> int:
    """Parse a human duration such as ``2 hours`` or ``30m`` into seconds."""

    match = _DURATION_PATTERN.match(value)
    if match is None:
        raise ValueError(
            f"invalid duration {value!r}; use for example '2 hours' or '30 minutes'"
        )
    amount = float(match.group(1))
    unit = (match.group(2) or "seconds").lower()
    seconds = int(round(amount * _UNIT_SECONDS[unit]))
    if seconds < 0:
        raise ValueError("duration must not be negative")
    return seconds


def _classification_schema(topic: str) -> StructType:
    fields = [
        StructField(field.name, field.dataType, nullable=True)
        for field in SILVER_TYPED_SCHEMAS[topic].fields
    ]
    fields.extend(
        StructField(name, StringType(), nullable=True) for name in ERROR_COLUMNS
    )
    return StructType(fields)


_CLASSIFICATION_SCHEMAS = MappingProxyType(
    {topic: _classification_schema(topic) for topic in SILVER_TOPICS}
)
_CLASSIFICATION_COLUMNS = MappingProxyType(
    {
        topic: tuple(field.name for field in schema.fields)
        for topic, schema in _CLASSIFICATION_SCHEMAS.items()
    }
)


def _parse_timestamp_hint(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed.astimezone(UTC)


def _extract_envelope_hints(raw: object) -> dict[str, Any]:
    """Best-effort metadata extraction for parse-failure quarantine rows."""

    hints: dict[str, Any] = {}
    if raw is None:
        return hints
    try:
        if isinstance(raw, (bytearray, memoryview)):
            raw = bytes(raw)
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8")
        if not isinstance(raw, str):
            return hints
        decoded = json.loads(raw)
    except (UnicodeDecodeError, ValueError, TypeError):
        return hints
    if not isinstance(decoded, dict):
        return hints
    if isinstance(decoded.get("event_id"), str) and decoded["event_id"]:
        hints["event_id"] = decoded["event_id"]
    if isinstance(decoded.get("event_type"), str) and decoded["event_type"]:
        hints["event_type"] = decoded["event_type"]
    version = decoded.get("schema_version")
    if type(version) is int:
        hints["schema_version"] = version
    event_time = _parse_timestamp_hint(decoded.get("event_time"))
    if event_time is not None:
        hints["event_time"] = event_time
    ingest_time = _parse_timestamp_hint(decoded.get("ingest_time"))
    if ingest_time is not None:
        hints["ingest_time"] = ingest_time
    return hints


def _validation_failure(
    topic: str, event: dict[str, Any]
) -> tuple[str, str, str] | None:
    """Return ``(reason, field, message)`` for Silver-only validation rules."""

    event_time = event["event_time"]
    ingest_time = event["ingest_time"]
    if ingest_time < event_time:
        return (
            SilverReason.INGEST_BEFORE_EVENT.value,
            "ingest_time",
            f"ingest_time {ingest_time.isoformat()} is before "
            f"event_time {event_time.isoformat()}",
        )

    if topic == SERVER_METRICS_TOPIC:
        payload = event["payload"]
        player_count = int(payload["player_count"])
        capacity = int(payload["capacity"])
        active_matches = int(payload["active_matches"])
        if player_count > capacity:
            return (
                SilverReason.PLAYER_COUNT_EXCEEDS_CAPACITY.value,
                "payload.player_count",
                f"player_count {player_count} exceeds capacity {capacity}",
            )
        if (player_count == 0) != (active_matches == 0):
            return (
                SilverReason.OCCUPANCY_DISAGREEMENT.value,
                "payload.active_matches",
                "player_count and active_matches must both be zero or both be "
                "positive",
            )
        if player_count < 2 * active_matches:
            return (
                SilverReason.TOO_FEW_PLAYERS_FOR_ACTIVE_MATCHES.value,
                "payload.player_count",
                f"player_count {player_count} is too small for "
                f"{active_matches} active matches",
            )
    return None


def classify_record(topic: str, raw: object) -> tuple[Any, ...]:
    """Parse and validate one Bronze value, returning a classifier tuple."""

    values: dict[str, Any] = {
        name: None for name in SILVER_TYPED_COLUMNS[topic]
    }
    error: dict[str, Any] = {name: None for name in ERROR_COLUMNS}

    if raw is None:
        error = {
            "error_stage": SilverStage.PARSE.value,
            "error_reason": "invalid_json",
            "error_field": None,
            "error_message": "record is not valid JSON",
        }
    else:
        if isinstance(raw, (bytearray, memoryview)):
            raw = bytes(raw)
        result = parse_record(topic, raw)  # type: ignore[arg-type]
        if isinstance(result, ParseFailure):
            hints = _extract_envelope_hints(raw)
            for name in (
                "event_id",
                "event_type",
                "schema_version",
                "event_time",
                "ingest_time",
            ):
                if name in hints:
                    values[name] = hints[name]
            error = {
                "error_stage": SilverStage.PARSE.value,
                "error_reason": result.reason.value,
                "error_field": result.field,
                "error_message": result.message,
            }
        elif isinstance(result, ParseSuccess):
            event = result.row
            for name in ENVELOPE_COLUMNS:
                values[name] = event[name]
            payload = event["payload"]
            for name in PAYLOAD_COLUMNS[topic]:
                values[name] = payload.get(name)

            validation = _validation_failure(topic, event)
            if validation is not None:
                reason, field, message = validation
                error = {
                    "error_stage": SilverStage.VALIDATION.value,
                    "error_reason": reason,
                    "error_field": field,
                    "error_message": message,
                }

    return tuple(
        [values[name] for name in SILVER_TYPED_COLUMNS[topic]]
        + [error[name] for name in ERROR_COLUMNS]
    )


def classify_batch(batch_df: DataFrame, topic: str) -> DataFrame:
    """Add the Silver classifier fields to one Bronze Delta micro-batch."""

    classifier = F.udf(
        lambda value: classify_record(topic, value),
        _CLASSIFICATION_SCHEMAS[topic],
    )
    enriched = batch_df.withColumn(
        "_silver_classified", classifier(F.col("value"))
    )
    typed_columns = [
        F.col(f"_silver_classified.{name}").alias(name)
        for name in _CLASSIFICATION_COLUMNS[topic]
    ]
    return enriched.select(
        F.col("value"),
        F.col("key"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("kafka_timestamp"),
        F.col("kafka_timestamp_type"),
        F.col("ingested_at"),
        *typed_columns,
    )


def deduplicate_candidates(candidates: DataFrame) -> DataFrame:
    """Keep one deterministic candidate per event_id within a micro-batch."""

    ordering = Window.partitionBy("event_id").orderBy(
        F.col("kafka_timestamp").asc_nulls_last(),
        F.col("partition").asc_nulls_last(),
        F.col("offset").asc_nulls_last(),
    )
    return (
        candidates.withColumn("_dedup_rank", F.row_number().over(ordering))
        .filter(F.col("_dedup_rank") == 1)
        .drop("_dedup_rank")
    )


def _failed_candidates(
    candidates: DataFrame,
    *,
    stage: SilverStage,
    reason: SilverReason,
    field: str,
    message: str,
) -> DataFrame:
    return (
        candidates.withColumn("error_stage", F.lit(stage.value))
        .withColumn("error_reason", F.lit(reason.value))
        .withColumn("error_field", F.lit(field))
        .withColumn("error_message", F.lit(message))
    )


def split_late_candidates(
    candidates: DataFrame,
    *,
    prior_max_event_time: datetime | None,
    watermark_delay_seconds: int,
) -> tuple[DataFrame, DataFrame]:
    """Split new event_id candidates into late quarantine and accepted rows.

    A row is late when its event_time is below the persisted high watermark
    minus the configured delay. The persisted high watermark is the maximum
    accepted event_time in Silver before this micro-batch, so the first bulk
    load and restarts remain deterministic.
    """

    if watermark_delay_seconds < 0:
        raise ValueError("watermark_delay_seconds must not be negative")
    if prior_max_event_time is None:
        late = candidates.filter(F.lit(False))
        late = _failed_candidates(
            late,
            stage=SilverStage.LATE,
            reason=SilverReason.LATE_EVENT_TIME,
            field="event_time",
            message="no prior watermark",
        )
        return late, candidates

    threshold = prior_max_event_time - timedelta(
        seconds=watermark_delay_seconds
    )
    message = (
        f"event_time is before the watermark threshold "
        f"{threshold.isoformat()} (watermark {prior_max_event_time.isoformat()}, "
        f"delay {watermark_delay_seconds}s)"
    )
    is_late = F.col("event_time") < F.lit(threshold)
    late = _failed_candidates(
        candidates.filter(is_late),
        stage=SilverStage.LATE,
        reason=SilverReason.LATE_EVENT_TIME,
        field="event_time",
        message=message,
    )
    accepted = candidates.filter(~is_late)
    return late, accepted


def silver_rows(
    accepted: DataFrame,
    topic: str,
    *,
    processed_at: datetime,
) -> DataFrame:
    """Project accepted classified rows into the partitioned Silver schema."""

    selects = []
    for name in SILVER_COLUMNS[topic]:
        if name == "source_topic":
            selects.append(F.col("topic").alias(name))
        elif name == "source_partition":
            selects.append(F.col("partition").alias(name))
        elif name == "source_offset":
            selects.append(F.col("offset").alias(name))
        elif name == "processed_at":
            selects.append(F.lit(processed_at).alias(name))
        elif name == "dt":
            selects.append(F.to_date(F.col("event_time")).alias(name))
        else:
            selects.append(F.col(name))
    return accepted.select(*selects)


def quarantine_rows(
    failures: DataFrame,
    *,
    failed_at: datetime,
) -> DataFrame:
    """Project classified failures into the shared quarantine schema."""

    selects = []
    for name in QUARANTINE_COLUMNS:
        if name == "source_topic":
            selects.append(F.col("topic").alias(name))
        elif name == "source_partition":
            selects.append(F.col("partition").alias(name))
        elif name == "source_offset":
            selects.append(F.col("offset").alias(name))
        elif name == "failed_stage":
            selects.append(F.col("error_stage").alias(name))
        elif name == "validator_version":
            selects.append(F.lit(VALIDATOR_VERSION).alias(name))
        elif name == "failed_at":
            selects.append(F.lit(failed_at).alias(name))
        else:
            selects.append(F.col(name))
    return failures.select(*selects)


def merge_silver(
    spark: SparkSession,
    rows: DataFrame,
    path: str,
    topic: str,
    *,
    batch_id: int,
) -> None:
    """Insert unseen event_ids, keeping the first accepted row per identifier."""

    view = f"_silver_merge_{topic}_{batch_id}_{uuid.uuid4().hex}"
    session = rows.sparkSession
    rows.createOrReplaceTempView(view)
    identifier = f"delta.`{path.replace('`', '``')}`"
    columns = SILVER_COLUMNS[topic]
    target_columns = ", ".join(f"`{name}`" for name in columns)
    source_columns = ", ".join(f"source.`{name}`" for name in columns)
    try:
        session.sql(
            f"MERGE INTO {identifier} AS target "
            f"USING {view} AS source "
            "ON target.event_id = source.event_id "
            "WHEN NOT MATCHED THEN "
            f"INSERT ({target_columns}) VALUES ({source_columns})"
        )
    finally:
        try:
            session.catalog.dropTempView(view)
        except Exception:
            pass


def quarantine_kafka_records(failures: DataFrame) -> DataFrame:
    """Build Kafka DLQ sink rows retaining original key/value bytes."""

    headers = kafka_headers(
        {
            "source_layer": F.lit("silver"),
            "source_topic": F.col("source_topic"),
            "source_partition": F.col("source_partition"),
            "source_offset": F.col("source_offset"),
            "source_timestamp": F.date_format(
                F.col("kafka_timestamp"), _TIMESTAMP_FORMAT
            ),
            "failed_stage": F.col("failed_stage"),
            "error_reason": F.col("error_reason"),
            "error_field": F.col("error_field"),
            "error_message": F.col("error_message"),
            "validator_version": F.col("validator_version"),
            "failed_at": F.date_format(
                F.col("failed_at"), _TIMESTAMP_FORMAT
            ),
        }
    )
    return failures.select(
        F.col("key"),
        F.col("value"),
        headers.alias("headers"),
    )


def _prior_max_event_time(
    spark: SparkSession, silver_path: str
) -> datetime | None:
    row = (
        spark.read.format("delta")
        .load(silver_path)
        .agg(F.max("event_time").alias("max_event_time"))
        .collect()[0]
    )
    return row["max_event_time"]


def process_batch(
    spark: SparkSession,
    batch_df: DataFrame,
    batch_id: int,
    *,
    target: TopicTarget,
    bootstrap_servers: str,
    watermark_delay_seconds: int,
    dlq_topic: str = DLQ_KAFKA_TOPIC,
    now: datetime | None = None,
) -> None:
    """Validate, deduplicate, merge, and quarantine one Bronze micro-batch."""

    if now is None:
        now = datetime.now(UTC)

    classified = classify_batch(batch_df, target.topic).persist(
        StorageLevel.MEMORY_AND_DISK
    )
    try:
        parse_validation_failures = classified.filter(
            F.col("error_stage").isNotNull()
        )
        candidates = deduplicate_candidates(
            classified.filter(F.col("error_stage").isNull())
        )

        existing_ids = (
            spark.read.format("delta")
            .load(target.paths.silver)
            .select("event_id")
            .distinct()
        )
        fresh_candidates = candidates.join(
            existing_ids, on="event_id", how="left_anti"
        )

        prior_max = _prior_max_event_time(spark, target.paths.silver)
        late, accepted = split_late_candidates(
            fresh_candidates,
            prior_max_event_time=prior_max,
            watermark_delay_seconds=watermark_delay_seconds,
        )
        failures = parse_validation_failures.unionByName(late)

        failed_rows = quarantine_rows(failures, failed_at=now)
        accepted_rows = silver_rows(
            accepted, target.topic, processed_at=now
        )

        has_failures = not failed_rows.isEmpty()
        has_accepted = not accepted_rows.isEmpty()

        if has_failures:
            append_idempotent(
                failed_rows,
                target.paths.dlq,
                app_id=target.quarantine_txn_app_id,
                batch_id=batch_id,
            )
        if has_accepted:
            merge_silver(
                spark,
                accepted_rows,
                target.paths.silver,
                target.topic,
                batch_id=batch_id,
            )
        if has_failures:
            write_kafka_records(
                quarantine_kafka_records(failed_rows),
                bootstrap_servers=bootstrap_servers,
                topic=dlq_topic,
            )
    finally:
        classified.unpersist()


def ensure_tables(spark: SparkSession, targets: Sequence[TopicTarget]) -> None:
    """Create or validate every Silver and quarantine table before streaming."""

    for target in targets:
        ensure_delta_table(
            spark,
            DeltaTableSpec(
                target.paths.silver,
                SILVER_DDL[target.topic],
                SILVER_SCHEMAS[target.topic],
                append_only=False,
                partition_columns=("dt",),
            ),
        )
        ensure_delta_table(
            spark,
            DeltaTableSpec(
                target.paths.dlq,
                QUARANTINE_DDL,
                QUARANTINE_SCHEMA,
            ),
        )


def _checkpoint_has_offsets(spark: SparkSession, checkpoint_path: str) -> bool:
    jvm = spark._jvm
    offset_path = jvm.org.apache.hadoop.fs.Path(
        f"{checkpoint_path.rstrip('/')}/offsets"
    )
    filesystem = offset_path.getFileSystem(
        spark._jsc.hadoopConfiguration()
    )
    return bool(filesystem.exists(offset_path))


def _start_query(
    spark: SparkSession, target: TopicTarget, args: argparse.Namespace
):
    reader = spark.readStream.format("delta")
    if not _checkpoint_has_offsets(spark, target.paths.checkpoint):
        reader = reader.option(
            "startingVersion", str(args.starting_version)
        )
    source = reader.load(target.paths.bronze)

    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        process_batch(
            spark,
            batch_df,
            batch_id,
            target=target,
            bootstrap_servers=args.bootstrap_servers,
            watermark_delay_seconds=args.watermark_delay_seconds,
            dlq_topic=args.dlq_topic,
        )

    writer = (
        source.writeStream.foreachBatch(write_batch)
        .option("checkpointLocation", target.paths.checkpoint)
        .queryName(f"silver-{target.topic}")
    )
    if args.once:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=args.trigger_interval)
    return writer.start()


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Validate, deduplicate, and type Bronze topics into Silver Delta "
            "tables. With no --topic, all six event topics run as independent "
            "queries."
        )
    )
    parser.add_argument(
        "--topic",
        action="append",
        choices=SILVER_TOPICS,
        dest="topics",
        help="Topic to process; may be repeated. Defaults to all topics.",
    )
    parser.add_argument("--bootstrap-servers", default="kafka:9092")
    parser.add_argument("--dlq-topic", default=DLQ_KAFKA_TOPIC)
    parser.add_argument("--bronze-root", default=DEFAULT_BRONZE_ROOT)
    parser.add_argument("--silver-root", default=DEFAULT_SILVER_ROOT)
    parser.add_argument(
        "--checkpoint-root", default=DEFAULT_CHECKPOINT_ROOT
    )
    parser.add_argument(
        "--watermark-delay",
        default=DEFAULT_WATERMARK_DELAY,
        help=(
            "Event-time lateness allowance, for example '2 hours'. Rows older "
            "than the persisted high watermark minus this delay are quarantined."
        ),
    )
    parser.add_argument(
        "--starting-version",
        type=int,
        default=0,
        help="Delta version to start a new Bronze read stream from.",
    )
    parser.add_argument(
        "--trigger-interval",
        default="10 seconds",
        help="Spark processing-time trigger for live mode.",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Process everything currently available, then exit.",
    )
    args = parser.parse_args(argv)
    args.topics = list(dict.fromkeys(args.topics or SILVER_TOPICS))
    if args.starting_version < 0:
        parser.error("--starting-version must be zero or greater")
    try:
        args.watermark_delay_seconds = parse_duration_seconds(
            args.watermark_delay
        )
    except ValueError as exc:
        parser.error(str(exc))
    if not args.once and not args.trigger_interval.strip():
        parser.error("--trigger-interval must not be empty")
    return args


def run(args: argparse.Namespace) -> None:
    if args.topics == list(SILVER_TOPICS):
        suffix = "all"
    else:
        suffix = "-".join(args.topics)
    spark = build_spark_session(f"silver-ingestion-{suffix}")
    queries = []

    try:
        targets = []
        for topic in args.topics:
            paths = silver_paths(
                topic,
                bronze_root=args.bronze_root,
                silver_root=args.silver_root,
                checkpoint_root=args.checkpoint_root,
            )
            stream_id = load_or_create_stream_id(
                spark,
                paths.checkpoint,
                identity_file=SILVER_STREAM_ID_FILE,
            )
            targets.append(
                TopicTarget(
                    topic=topic,
                    paths=paths,
                    quarantine_txn_app_id=transaction_app_id(
                        "silver-dlq", stream_id, topic
                    ),
                )
            )

        ensure_tables(spark, targets)
        for target in targets:
            queries.append(_start_query(spark, target, args))
            print(
                f"Started silver-{target.topic}: "
                f"bronze={target.paths.bronze} "
                f"silver={target.paths.silver} "
                f"checkpoint={target.paths.checkpoint}",
                flush=True,
            )

        wait_for_queries(queries, expect_completion=args.once)
    finally:
        stop_queries(queries)
        spark.stop()


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        run(args)
    except KeyboardInterrupt:
        return 130
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
