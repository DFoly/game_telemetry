"""Tests for Step 4 fresh-state and orchestration helpers."""

from __future__ import annotations

import json

from scripts import verify_bronze_recovery as verify


class _FakeS3:
    def __init__(
        self,
        buckets: tuple[str, ...] = (),
        objects: dict[str, set[str]] | None = None,
        bodies: dict[str, bytes] | None = None,
    ) -> None:
        self._buckets = buckets
        self._objects = objects or {}
        self._bodies = bodies or {}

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

    def get_object(self, *, Bucket: str, Key: str):
        body = self._bodies[Key]

        class _Body:
            def read(inner_self):
                return body

        return {"Body": _Body()}


def _fresh_ranges():
    return {
        topic: {0: (0, 0)}
        for topic in (*verify.EXPECTED_TOPICS, verify.DLQ_TOPIC)
    }


def test_fresh_state_accepts_empty_buckets_and_topics(monkeypatch) -> None:
    monkeypatch.setattr(
        verify, "_topic_ranges", lambda bootstrap, topics: _fresh_ranges()
    )
    assert verify._state_issues(_FakeS3(), "localhost:9094") == []


def test_fresh_state_detects_minio_objects_and_expired_topics(monkeypatch) -> None:
    ranges = _fresh_ranges()
    ranges["session_events"] = {0: (2269, 2269)}
    ranges["dlq"] = {0: (0, 1)}
    monkeypatch.setattr(verify, "_topic_ranges", lambda bootstrap, topics: ranges)
    s3 = _FakeS3(
        buckets=("bronze", "checkpoints"),
        objects={
            "bronze": {"purchases/_delta_log/00000000000000000000.json"},
            "checkpoints": {"bronze/session_events/offsets/0"},
        },
    )

    issues = verify._state_issues(s3, "localhost:9094")

    assert any("s3a://bronze/purchases/" in issue for issue in issues)
    assert any("s3a://checkpoints/bronze" in issue for issue in issues)
    assert any(
        "Kafka topic session_events[0] is not fresh" in issue
        for issue in issues
    )
    assert any("Kafka topic dlq[0] is not fresh" in issue for issue in issues)


def test_delta_added_records_ignores_setup_commits_and_sums_adds() -> None:
    prefix = "session_events/_delta_log/"
    keys = [
        f"{prefix}00000000000000000000.json",
        f"{prefix}00000000000000000001.json",
        f"{prefix}00000000000000000002.json",
    ]
    bodies = {
        keys[0]: (json.dumps({"commitInfo": {"operation": "CREATE TABLE"}}) + "\n").encode(),
        keys[1]: (json.dumps({"commitInfo": {"operation": "SET TBLPROPERTIES"}}) + "\n").encode(),
        keys[2]: "\n".join(
            [
                json.dumps({"commitInfo": {"operation": "WRITE"}}),
                json.dumps({"add": {"path": "part-0.parquet", "stats": json.dumps({"numRecords": 10})}}),
                json.dumps({"add": {"path": "part-1.parquet", "stats": json.dumps({"numRecords": 7})}}),
            ]
        ).encode(),
    }
    s3 = _FakeS3(
        objects={"bronze": set(keys)},
        bodies={key: bodies[key] for key in keys},
    )

    assert verify._delta_added_records(s3, "session_events") == 17


def test_table_identities_read_version_zero_metadata() -> None:
    keys = {
        "bronze": "session_events/_delta_log/00000000000000000000.json",
        "dlq": "_dlq/session_events/_delta_log/00000000000000000000.json",
    }
    bodies = {}
    for label, key in keys.items():
        metadata = json.dumps(
            {
                "metaData": {
                    "id": f"table-{label}",
                    "schemaString": f"schema-{label}",
                }
            }
        )
        bodies[key] = (json.dumps({"commitInfo": {"operation": "CREATE TABLE"}}) + "\n" + metadata + "\n").encode()
    s3 = _FakeS3(
        objects={"bronze": set(keys.values())},
        bodies=bodies,
    )

    identities = verify._table_identities(s3, ["session_events"])

    assert identities == {
        "bronze/session_events": ("table-bronze", "schema-bronze"),
        "dlq/session_events": ("table-dlq", "schema-dlq"),
    }


def test_stream_env_clears_unused_tuning(monkeypatch) -> None:
    monkeypatch.setenv("TOPIC", "purchases")
    monkeypatch.setenv("ONCE", "1")
    monkeypatch.setenv("MAX_OFFSETS_PER_TRIGGER", "99")
    monkeypatch.setenv("TRIGGER_INTERVAL", "1 hour")

    env = verify._stream_env(once=False)

    assert env["TOPIC"] == ""
    assert env["ONCE"] == "0"
    assert "MAX_OFFSETS_PER_TRIGGER" not in env
    assert "TRIGGER_INTERVAL" not in env


def test_source_topics_are_created_and_existing_topics_get_retention(
    monkeypatch,
) -> None:
    created: list[object] = []
    altered: list[object] = []

    class _Future:
        def result(self, timeout=None):
            return None

    class _Admin:
        def __init__(self, _config):
            pass

        def create_topics(self, specs):
            created.extend(specs)
            return {spec.topic: _Future() for spec in specs}

        def incremental_alter_configs(self, resources):
            altered.extend(resources)
            return {resource: _Future() for resource in resources}

    monkeypatch.setattr(verify, "AdminClient", _Admin)
    monkeypatch.setattr(
        verify,
        "_topic_ranges",
        lambda bootstrap, topics: {
            topic: ({0: (0, 0)} if topic == "purchases" else {})
            for topic in topics
        },
    )

    verify._configure_source_topics("localhost:9094")

    assert len(created) == len(verify.EXPECTED_TOPICS) - 1
    assert {spec.topic for spec in created} == set(verify.EXPECTED_TOPICS) - {
        "purchases"
    }
    assert all(spec.config["retention.ms"] == "-1" for spec in created)
    assert len(altered) == 1
    assert altered[0].name == "purchases"
    assert {
        entry.name: entry.value for entry in altered[0].incremental_configs
    } == {"retention.ms": "-1", "retention.bytes": "-1"}
