"""Pure reconciliation contracts for Bronze backfill verification.

The host verifier computes expectations from a JSONL dump and compares them
with aggregates produced by the Spark verification job. Keeping the canonical
record encoding here ensures both sides use exactly the same definition.
"""

from __future__ import annotations

import base64
import hashlib
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from generators.contracts import (
    GAMEPLAY_TOPIC,
    MATCH_TOPIC,
    PURCHASES_TOPIC,
    REPORTS_TOPIC,
    SERVER_METRICS_TOPIC,
    SESSION_TOPIC,
    event_key,
)

CANONICAL_SEPARATOR = "\x00"
CHECKSUM_SEPARATOR = "\n"
NULL_FIELD = "<null>"

# Kafka and Delta store record timestamps at millisecond precision.
EXPECTED_TOPICS = (
    SESSION_TOPIC,
    MATCH_TOPIC,
    GAMEPLAY_TOPIC,
    PURCHASES_TOPIC,
    REPORTS_TOPIC,
    SERVER_METRICS_TOPIC,
)


def timestamp_to_epoch_ms(value: datetime) -> int:
    """Convert a timezone-aware timestamp the same way the Kafka sink does."""

    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamp must include a timezone offset")
    return int(value.timestamp() * 1000)


def canonical_record_text(
    topic: str,
    key: bytes | None,
    value: bytes | None,
    timestamp_ms: int | None,
) -> str:
    """Encode the fields reconciled between dump and Bronze unambiguously."""

    def encode_binary(field: bytes | None) -> str:
        if field is None:
            return NULL_FIELD
        return base64.b64encode(bytes(field)).decode("ascii")

    timestamp = NULL_FIELD if timestamp_ms is None else str(timestamp_ms)
    return CANONICAL_SEPARATOR.join(
        (topic, encode_binary(key), encode_binary(value), timestamp)
    )


def record_fingerprint(
    topic: str,
    key: bytes | None,
    value: bytes | None,
    timestamp_ms: int | None,
) -> str:
    """Hash one raw Kafka record identity.

    Partition and offset are intentionally excluded: they are assigned by
    Kafka, while the dump determines topic, key, value and ingest timestamp.
    """

    canonical = canonical_record_text(topic, key, value, timestamp_ms)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def multiset_checksum(fingerprints: Iterable[str]) -> str:
    """Hash record fingerprints while preserving duplicate multiplicity."""

    ordered = sorted(fingerprints)
    return hashlib.sha256(CHECKSUM_SEPARATOR.join(ordered).encode("ascii")).hexdigest()


@dataclass(frozen=True, slots=True)
class ExpectedTopic:
    count: int
    checksum: str
    duplicate_event_ids: int = 0


@dataclass(frozen=True, slots=True)
class PartitionResult:
    count: int
    min_offset: int | None
    max_offset: int | None
    distinct_offsets: int


@dataclass(frozen=True, slots=True)
class TopicResult:
    count: int
    checksum: str
    partitions: Mapping[int, PartitionResult]


@dataclass(frozen=True, slots=True)
class VerificationResults:
    bronze: Mapping[str, TopicResult]
    dlq: Mapping[str, TopicResult]


def expected_from_dump_lines(
    lines: Iterable[Any],
) -> dict[str, ExpectedTopic]:
    """Build replayable per-topic expectations from ``BackfillDump.lines``.

    Only ``kind == "normal"`` records cross ``replay-dump``; malformed and
    schema-changed values are skipped by that command.
    """

    fingerprints: dict[str, list[str]] = defaultdict(list)
    event_ids: dict[str, list[str]] = defaultdict(list)

    for line in lines:
        if line.kind != "normal" or line.event is None:
            continue
        topic = line.topic
        event = line.event
        key = event_key(topic, event).encode("utf-8")
        timestamp_ms = timestamp_to_epoch_ms(event.ingest_time)
        fingerprints[topic].append(
            record_fingerprint(topic, key, line.raw, timestamp_ms)
        )
        event_ids[topic].append(event.event_id)

    result: dict[str, ExpectedTopic] = {}
    for topic, values in fingerprints.items():
        counts = Counter(event_ids[topic])
        duplicates = sum(value - 1 for value in counts.values() if value > 1)
        result[topic] = ExpectedTopic(
            count=len(values),
            checksum=multiset_checksum(values),
            duplicate_event_ids=duplicates,
        )
    return result


def results_from_json(payload: Mapping[str, Any]) -> VerificationResults:
    """Parse the marker JSON emitted by the Spark verification job."""

    def topic_result(raw: Mapping[str, Any]) -> TopicResult:
        partitions = {
            int(partition): PartitionResult(
                count=int(stats["count"]),
                min_offset=(
                    None
                    if stats.get("min_offset") is None
                    else int(stats["min_offset"])
                ),
                max_offset=(
                    None
                    if stats.get("max_offset") is None
                    else int(stats["max_offset"])
                ),
                distinct_offsets=int(stats["distinct_offsets"]),
            )
            for partition, stats in raw.get("partitions", {}).items()
        }
        return TopicResult(
            count=int(raw["count"]),
            checksum=str(raw["checksum"]),
            partitions=partitions,
        )

    bronze = {
        topic: topic_result(raw)
        for topic, raw in payload.get("bronze", {}).items()
    }
    dlq = {
        topic: topic_result(raw)
        for topic, raw in payload.get("dlq", {}).items()
    }
    return VerificationResults(bronze=bronze, dlq=dlq)


def compare_table(
    expected: Mapping[str, ExpectedTopic],
    actual: Mapping[str, TopicResult],
    *,
    table: str,
) -> list[str]:
    """Return mismatch messages; an empty list means exact equality."""

    errors: list[str] = []
    expected_topics = set(expected)
    actual_topics = set(actual)

    for topic in sorted(actual_topics - expected_topics):
        errors.append(f"{table}: unexpected topic {topic!r} in results")
    for topic in sorted(expected_topics):
        if topic not in actual:
            errors.append(f"{table}: missing topic {topic!r}")
            continue
        want = expected[topic]
        got = actual[topic]
        if got.count != want.count:
            errors.append(
                f"{table} {topic}: count {got.count} != expected {want.count}"
            )
        if got.checksum != want.checksum:
            errors.append(
                f"{table} {topic}: checksum {got.checksum} != expected {want.checksum}"
            )
    return errors


def validate_partition_coverage(
    actual: Mapping[str, TopicResult],
    broker_ranges: Mapping[str, Mapping[int, tuple[int, int]]],
    *,
    topics: Iterable[str] = EXPECTED_TOPICS,
) -> list[str]:
    """Check contiguous, duplicate-free Kafka offset coverage per partition."""

    errors: list[str] = []
    topic_list = list(topics)
    for topic in topic_list:
        result = actual.get(topic)
        if result is None:
            errors.append(f"partition check: missing topic {topic!r}")
            continue
        ranges = broker_ranges.get(topic, {})
        non_empty = {
            partition: (low, high)
            for partition, (low, high) in ranges.items()
            if high > low
        }
        actual_partitions = set(result.partitions)
        expected_partitions = set(non_empty)
        if actual_partitions != expected_partitions:
            errors.append(
                f"{topic}: Bronze partitions {sorted(actual_partitions)} "
                f"!= Kafka partitions {sorted(expected_partitions)}"
            )
        for partition in sorted(actual_partitions & expected_partitions):
            low, high = non_empty[partition]
            stats = result.partitions[partition]
            expected_count = high - low
            if stats.count != expected_count:
                errors.append(
                    f"{topic}[{partition}]: count {stats.count} "
                    f"!= Kafka range {expected_count}"
                )
            if stats.min_offset != low:
                errors.append(
                    f"{topic}[{partition}]: min offset {stats.min_offset} "
                    f"!= {low}"
                )
            if stats.max_offset != high - 1:
                errors.append(
                    f"{topic}[{partition}]: max offset {stats.max_offset} "
                    f"!= {high - 1}"
                )
            if stats.distinct_offsets != stats.count:
                errors.append(
                    f"{topic}[{partition}]: duplicate source offsets "
                    f"({stats.distinct_offsets} distinct/{stats.count} rows)"
                )
            if stats.distinct_offsets != expected_count:
                errors.append(
                    f"{topic}[{partition}]: distinct offsets "
                    f"{stats.distinct_offsets} != {expected_count}"
                )
    for topic in sorted(set(actual) - set(topic_list)):
        errors.append(f"partition check: unexpected topic {topic!r}")
    return errors


def empty_expectations(
    topics: Iterable[str] = EXPECTED_TOPICS,
) -> dict[str, ExpectedTopic]:
    """Expected stats for an empty table, such as the Step 4 DLQ."""

    checksum = multiset_checksum(())
    return {
        topic: ExpectedTopic(count=0, checksum=checksum)
        for topic in topics
    }
