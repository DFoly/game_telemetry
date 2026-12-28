"""Tests for Step 5 Silver verification helpers."""

from __future__ import annotations

import json

from generators.config import load_config
from generators.contracts import SESSION_TOPIC
from spark.reconciliation import EXPECTED_TOPICS
from spark.silver_reconciliation import (
    ExpectedSilverTopic,
    event_ids_checksum,
)
from scripts import verify_silver as verify


class _FakeS3:
    def __init__(
        self,
        buckets: tuple[str, ...] = (),
        objects: dict[str, set[str]] | None = None,
    ) -> None:
        self._buckets = buckets
        self._objects = objects or {}

    def list_buckets(self):
        return {"Buckets": [{"Name": name} for name in self._buckets]}

    def list_objects_v2(self, *, Bucket: str, Prefix: str, **kwargs):
        keys = sorted(
            k for k in self._objects.get(Bucket, set()) if k.startswith(Prefix)
        )
        max_keys = kwargs.get("MaxKeys")
        if max_keys is not None:
            keys = keys[: int(max_keys)]
        return {
            "KeyCount": len(keys),
            "Contents": [{"Key": k} for k in keys],
        }


def _fresh_ranges():
    return {
        topic: {partition: (0, 0) for partition in range(3)}
        for topic in EXPECTED_TOPICS
    } | {verify.DLQ_TOPIC: {0: (0, 0)}}


def test_silver_image_check_fails_when_job_is_missing(monkeypatch) -> None:
    class _Result:
        returncode = 1

    monkeypatch.setattr(verify, "_run", lambda *args, **kwargs: _Result())

    try:
        verify._require_silver_image()
    except verify.VerificationError as exc:
        assert "make up-core" in str(exc)
    else:
        raise AssertionError("missing Silver job should fail verification")


def test_step5_scenario_enables_all_noise_classes() -> None:
    config = load_config("generators/scenarios/verify_step5.yaml")

    verify._validate_scenario(config)
    assert config.delivery.duplicate_probability > 0
    assert config.delivery.late_flush_probability > 0
    assert config.delivery.malformed_probability > 0
    assert config.delivery.schema_change_probability > 0


def test_verify_rejects_scenario_without_all_noise_classes() -> None:
    config = load_config("generators/scenarios/verify_step5.yaml")
    disabled = config.model_copy(
        update={
            "delivery": config.delivery.model_copy(
                update={"late_flush_probability": 0.0}
            )
        }
    )

    try:
        verify._validate_scenario(disabled)
    except verify.VerificationError as exc:
        assert "late_flush_probability" in str(exc)
        assert "duplicate_probability" not in str(exc)
    else:
        raise AssertionError("verification must reject missing late flush")


def test_crafted_records_are_valid_contracts_with_expected_failures() -> None:
    config = load_config("generators/scenarios/verify_step5.yaml")
    records = verify.crafted_records(config)

    assert [record.topic for record in records] == [
        SESSION_TOPIC,
        SESSION_TOPIC,
    ]
    assert len({record.event_id for record in records}) == 2
    assert [record.expected_reason for record in records] == [
        verify.CRAFTED_VALIDATION_REASON,
        verify.CRAFTED_LATE_REASON,
    ]

    validation = json.loads(records[0].value)
    assert validation["ingest_time"] < validation["event_time"]
    late = json.loads(records[1].value)
    assert late["ingest_time"] > late["event_time"]
    assert late["event_time"] < config.start_time.isoformat().replace(
        "+00:00", "Z"
    )


def test_fresh_state_accepts_empty_layers_and_topics(monkeypatch) -> None:
    monkeypatch.setattr(
        verify, "_topic_ranges", lambda bootstrap, topics: _fresh_ranges()
    )

    assert verify._fresh_state_issues(_FakeS3(), "localhost:9094") == []


def test_fresh_state_detects_objects_in_every_layer(monkeypatch) -> None:
    ranges = _fresh_ranges()
    ranges["purchases"] = {0: (0, 4)}
    ranges["dlq"] = {0: (0, 1)}
    monkeypatch.setattr(verify, "_topic_ranges", lambda bootstrap, topics: ranges)
    s3 = _FakeS3(
        buckets=("bronze", "silver", "checkpoints"),
        objects={
            "bronze": {"purchases/_delta_log/00000000000000000000.json"},
            "silver": {"_dlq/session_events/_delta_log/000.json"},
            "checkpoints": {
                "bronze/session_events/offsets/0",
                "silver/purchases/commits/0",
            },
        },
    )

    issues = verify._fresh_state_issues(s3, "localhost:9094")

    assert any("s3a://bronze/purchases/" in issue for issue in issues)
    assert any("s3a://silver/_dlq/" in issue for issue in issues)
    assert any("s3a://checkpoints/bronze" in issue for issue in issues)
    assert any("s3a://checkpoints/silver" in issue for issue in issues)
    assert any("Kafka topic purchases[0]" in issue for issue in issues)
    assert any("Kafka topic dlq[0]" in issue for issue in issues)


def test_crafted_source_ranges_allow_only_crafted_increments() -> None:
    config = load_config("generators/scenarios/verify_step5.yaml")
    crafted = verify.crafted_records(config)
    before = {
        topic: {partition: (0, 0) for partition in range(3)}
        for topic in EXPECTED_TOPICS
    }
    after = {
        topic: dict(partitions) for topic, partitions in before.items()
    }
    after[SESSION_TOPIC][0] = (0, 1)
    after[SESSION_TOPIC][1] = (0, 1)

    verify._check_crafted_source_ranges(before, after, crafted)

    after[SESSION_TOPIC][1] = (0, 0)
    try:
        verify._check_crafted_source_ranges(before, after, crafted)
    except verify.VerificationError as exc:
        assert "crafted publish added 1 records, expected 2" in str(exc)
    else:
        raise AssertionError("missing crafted record should fail")


def test_silver_stream_env_clears_unused_overrides(monkeypatch) -> None:
    monkeypatch.setenv("TOPIC", "purchases")
    monkeypatch.setenv("ONCE", "0")
    monkeypatch.setenv("WATERMARK_DELAY", "1 hour")
    monkeypatch.setenv("TRIGGER_INTERVAL", "1 hour")
    monkeypatch.setenv("STARTING_VERSION", "9")

    env = verify._silver_stream_env(once=True)

    assert env["TOPIC"] == ""
    assert env["ONCE"] == "1"
    assert "WATERMARK_DELAY" not in env
    assert "TRIGGER_INTERVAL" not in env
    assert "STARTING_VERSION" not in env


def test_compare_results_accepts_exact_silver_and_quarantine() -> None:
    config = load_config("generators/scenarios/verify_step5.yaml")
    crafted = verify.crafted_records(config)
    expected = {
        topic: ExpectedSilverTopic(
            normal_records=0,
            corrupt_records=0,
            unique_event_ids=0,
            event_ids_checksum=event_ids_checksum([]),
        )
        for topic in EXPECTED_TOPICS
    }
    expected[SESSION_TOPIC] = ExpectedSilverTopic(
        normal_records=3,
        corrupt_records=1,
        unique_event_ids=2,
        event_ids_checksum=event_ids_checksum(["e1", "e2"]),
    )
    results = {
        "bronze": {topic: 0 for topic in EXPECTED_TOPICS},
        "bronze_dlq": {topic: 0 for topic in EXPECTED_TOPICS},
        "silver": {
            topic: {
                "count": 0,
                "distinct_event_ids": 0,
                "event_ids_checksum": event_ids_checksum([]),
                "invalid_dt_rows": 0,
                "invalid_ingest_rows": 0,
                "partition_columns": ["dt"],
            }
            for topic in EXPECTED_TOPICS
        },
        "silver_dlq": {
            topic: {"count": 0, "by_reason": {}}
            for topic in EXPECTED_TOPICS
        },
    }
    results["bronze"][SESSION_TOPIC] = 5
    results["bronze_dlq"][SESSION_TOPIC] = 1
    results["silver"][SESSION_TOPIC] = {
        "count": 2,
        "distinct_event_ids": 2,
        "event_ids_checksum": event_ids_checksum(["e1", "e2"]),
        "invalid_dt_rows": 0,
        "invalid_ingest_rows": 0,
        "partition_columns": ["dt"],
    }
    results["silver_dlq"][SESSION_TOPIC] = {
        "count": 2,
        "by_reason": {
            verify.CRAFTED_VALIDATION_REASON: 1,
            verify.CRAFTED_LATE_REASON: 1,
        },
    }
    raw_expected = {topic: 0 for topic in EXPECTED_TOPICS}
    raw_expected[SESSION_TOPIC] = 4

    errors = verify._compare_results(
        expected,
        raw_expected,
        crafted,
        results,
        dlq_messages=3,
    )
    assert errors == []

    results["silver"][SESSION_TOPIC]["count"] = 3
    results["silver"][SESSION_TOPIC]["distinct_event_ids"] = 2
    results["silver_dlq"][SESSION_TOPIC]["by_reason"] = {
        verify.CRAFTED_LATE_REASON: 2,
    }
    errors = verify._compare_results(
        expected,
        raw_expected,
        crafted,
        results,
        dlq_messages=2,
    )
    assert any("duplicate event_id" in error for error in errors)
    assert any("silver dlq session_events: reasons" in error for error in errors)
    assert any("Kafka dlq" in error for error in errors)
