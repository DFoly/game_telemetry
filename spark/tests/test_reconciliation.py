"""Pure reconciliation checks shared by the verifier and Spark job."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

from generators.backfill import backfill_summary, read_backfill_dump
from generators.config import load_config
from generators.contracts import SESSION_TOPIC, event_key
from generators.runner import run_simulation
from generators.sinks import FileSink
from spark.reconciliation import (
    EXPECTED_TOPICS,
    ExpectedTopic,
    PartitionResult,
    TopicResult,
    canonical_record_text,
    compare_table,
    empty_expectations,
    expected_from_dump_lines,
    multiset_checksum,
    record_fingerprint,
    results_from_json,
    timestamp_to_epoch_ms,
    validate_partition_coverage,
)


def test_fingerprint_is_order_sensitive_to_fields_and_handles_nulls() -> None:
    timestamp = datetime(2026, 1, 5, 18, 0, tzinfo=UTC)
    timestamp_ms = timestamp_to_epoch_ms(timestamp)

    first = record_fingerprint("session_events", b"p1", b"value", timestamp_ms)
    reordered = record_fingerprint(
        "session_events", b"value", b"p1", timestamp_ms
    )
    null_timestamp = record_fingerprint(
        "session_events", b"p1", b"value", None
    )

    assert first != reordered
    assert first != null_timestamp
    assert canonical_record_text(
        "session_events", None, b"value", timestamp_ms
    ).split("\x00")[1] == "<null>"


def test_multiset_checksum_tracks_duplicate_multiplicity() -> None:
    one = record_fingerprint("session_events", b"k", b"v", 1000)
    two = record_fingerprint("session_events", b"k", b"v", 2000)

    assert multiset_checksum([two, one]) == multiset_checksum([one, two])
    assert multiset_checksum([one, one, two]) != multiset_checksum([one, two])
    assert multiset_checksum(()) == empty_expectations([SESSION_TOPIC])[
        SESSION_TOPIC
    ].checksum


def test_timestamp_conversion_requires_a_timezone() -> None:
    naive = datetime(2026, 1, 5, 18, 0)
    with_exc = None
    try:
        timestamp_to_epoch_ms(naive)
    except ValueError as exc:
        with_exc = exc
    assert with_exc is not None

    aware = datetime(
        2026, 1, 5, 19, 0, tzinfo=timezone(timedelta(hours=1))
    )
    assert timestamp_to_epoch_ms(aware) == timestamp_to_epoch_ms(
        datetime(2026, 1, 5, 18, 0, tzinfo=UTC)
    )


def test_expectation_matches_replayable_dump_records(tmp_path) -> None:
    config = load_config("generators/scenarios/verify_step4.yaml")
    dump_dir = tmp_path / "dump"
    sink = FileSink(dump_dir, run_id="verify")
    world = run_simulation(config, sink, speed=0.0)
    dump = read_backfill_dump(dump_dir, config)
    summary = backfill_summary(dump)

    assert world.events_corrupted == 0
    assert summary.malformed == summary.schema_changed == summary.invalid == 0
    assert summary.normal == summary.records
    assert summary.duplicates > 0

    expected = expected_from_dump_lines(dump.lines)
    assert set(expected) == set(EXPECTED_TOPICS)
    total = sum(item.count for item in expected.values())
    assert total == summary.records
    assert sum(item.duplicate_event_ids for item in expected.values()) == (
        summary.duplicates
    )

    for topic in EXPECTED_TOPICS:
        fingerprints = _expected_fingerprints(dump.lines, topic)
        assert expected[topic].checksum == multiset_checksum(fingerprints)


def _expected_fingerprints(lines, topic: str) -> list[str]:
    result = []
    for line in lines:
        if line.kind != "normal" or line.event is None or line.topic != topic:
            continue
        result.append(
            record_fingerprint(
                topic,
                event_key(topic, line.event).encode("utf-8"),
                line.raw,
                timestamp_to_epoch_ms(line.event.ingest_time),
            )
        )
    return result


def test_compare_table_reports_count_checksum_and_topic_errors() -> None:
    expected = {
        SESSION_TOPIC: ExpectedTopic(count=2, checksum="right"),
    }
    good = {
        SESSION_TOPIC: TopicResult(count=2, checksum="right", partitions={}),
    }
    assert compare_table(expected, good, table="bronze") == []

    wrong = {
        SESSION_TOPIC: TopicResult(count=1, checksum="bad", partitions={}),
    }
    errors = compare_table(expected, wrong, table="bronze")
    assert any("count 1 != expected 2" in error for error in errors)
    assert any("checksum bad != expected right" in error for error in errors)

    missing = compare_table(expected, {}, table="dlq")
    assert missing == ["dlq: missing topic 'session_events'"]


def test_partition_coverage_detects_gaps_and_retry_duplicates() -> None:
    ranges = {SESSION_TOPIC: {0: (0, 3)}}
    contiguous = {
        SESSION_TOPIC: TopicResult(
            count=3,
            checksum="ignored",
            partitions={0: PartitionResult(3, 0, 2, 3)},
        )
    }
    assert (
        validate_partition_coverage(
            contiguous, ranges, topics=[SESSION_TOPIC]
        )
        == []
    )

    duplicate = {
        SESSION_TOPIC: TopicResult(
            count=4,
            checksum="ignored",
            partitions={0: PartitionResult(4, 0, 2, 3)},
        )
    }
    errors = validate_partition_coverage(
        duplicate, ranges, topics=[SESSION_TOPIC]
    )
    assert any("duplicate source offsets" in error for error in errors)

    gap = {
        SESSION_TOPIC: TopicResult(
            count=2,
            checksum="ignored",
            partitions={0: PartitionResult(2, 0, 2, 2)},
        )
    }
    errors = validate_partition_coverage(gap, ranges, topics=[SESSION_TOPIC])
    assert any("count 2 != Kafka range 3" in error for error in errors)


def test_results_json_restores_partition_numbers() -> None:
    payload = {
        "bronze": {
            SESSION_TOPIC: {
                "count": 2,
                "checksum": "abc",
                "partitions": {
                    "0": {
                        "count": 2,
                        "min_offset": 0,
                        "max_offset": 1,
                        "distinct_offsets": 2,
                    }
                },
            }
        },
        "dlq": {},
    }
    parsed = results_from_json(payload)
    assert parsed.bronze[SESSION_TOPIC].partitions[0].max_offset == 1
    assert parsed.dlq == {}
