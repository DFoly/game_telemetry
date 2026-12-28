"""Tests for the declared Kafka topic contract and reconciliation."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

from scripts import manage_topics as topics


class _Future:
    def __init__(self, result: Any = None, error: Exception | None = None) -> None:
        self._result = result
        self._error = error

    def result(self, timeout: float | None = None):
        if self._error is not None:
            raise self._error
        return self._result


class _FakeAdmin:
    """In-memory stand-in for confluent_kafka.admin.AdminClient."""

    def __init__(self, state: dict[str, dict[str, Any]]) -> None:
        self.topics = state
        self.describe_calls: list[list[str]] = []
        self.create_calls: list[list[Any]] = []
        self.alter_calls: list[list[Any]] = []
        self.create_errors: dict[str, Exception] = {}
        self.alter_errors: dict[str, Exception] = {}

    def list_topics(self, timeout: float | None = None):
        metadata = {}
        for name, state in self.topics.items():
            partitions = {
                index: SimpleNamespace(
                    id=index, replicas=list(range(replica_count))
                )
                for index, replica_count in enumerate(state["replica_counts"])
            }
            metadata[name] = SimpleNamespace(partitions=partitions, error=None)
        return SimpleNamespace(topics=metadata)

    def describe_configs(self, resources):
        self.describe_calls.append([resource.name for resource in resources])
        futures = {}
        for resource in resources:
            entries = {
                name: SimpleNamespace(name=name, value=value)
                for name, value in self.topics[resource.name]["config"].items()
            }
            futures[resource] = _Future(entries)
        return futures

    def create_topics(self, specs):
        self.create_calls.append(list(specs))
        futures = {}
        for spec in specs:
            error = self.create_errors.get(spec.topic)
            if error is not None:
                futures[spec.topic] = _Future(error=error)
                continue
            self.topics[spec.topic] = {
                "replica_counts": [spec.replication_factor] * spec.num_partitions,
                "config": dict(spec.config),
            }
            futures[spec.topic] = _Future()
        return futures

    def incremental_alter_configs(self, resources):
        self.alter_calls.append(list(resources))
        futures = {}
        for resource in resources:
            error = self.alter_errors.get(resource.name)
            if error is not None:
                futures[resource] = _Future(error=error)
                continue
            if resource.name not in self.topics:
                futures[resource] = _Future(error=RuntimeError("unknown topic"))
                continue
            for entry in resource.incremental_configs:
                self.topics[resource.name]["config"][entry.name] = entry.value
            futures[resource] = _Future()
        return futures


def _compliant_state() -> dict[str, dict[str, Any]]:
    return {
        spec.name: {
            "replica_counts": [spec.replication_factor] * spec.partitions,
            "config": dict(spec.config),
        }
        for spec in topics.TOPIC_SPECS
    }


def test_topic_specs_cover_six_sources_and_dlq() -> None:
    assert [spec.name for spec in topics.TOPIC_SPECS] == [
        *topics.SOURCE_TOPICS,
        topics.DLQ_TOPIC,
    ]
    assert len(topics.SOURCE_TOPICS) == 6
    for name in topics.SOURCE_TOPICS:
        spec = topics.TOPIC_SPECS_BY_NAME[name]
        assert (spec.partitions, spec.replication_factor) == (3, 1)
        assert dict(spec.config) == {
            "cleanup.policy": "delete",
            "retention.bytes": "-1",
            "retention.ms": "-1",
        }
    dlq = topics.TOPIC_SPECS_BY_NAME[topics.DLQ_TOPIC]
    assert (dlq.partitions, dlq.replication_factor) == (1, 1)
    assert dict(dlq.config) == dict(topics.TOPIC_CONFIG)


def test_check_contract_passes_compliant_topics() -> None:
    admin = _FakeAdmin(_compliant_state())

    assert topics.check_topic_contract(admin) == []
    assert admin.create_calls == []
    assert admin.alter_calls == []


def test_check_contract_reports_missing_topology_and_config_issues() -> None:
    state = _compliant_state()
    del state["session_events"]
    state["purchases"]["replica_counts"] = [1, 2, 1]
    state["reports"]["replica_counts"] = [1, 1]
    state["dlq"]["config"]["retention.ms"] = "604800000"
    state["server_metrics"]["config"]["cleanup.policy"] = "compact"
    admin = _FakeAdmin(state)

    issues = topics.check_topic_contract(admin)
    text = "\n".join(issues)

    assert "session_events: missing" in text
    assert "purchases: partition replica counts are [1, 2], expected 1" in text
    assert "reports: has 2 partitions, expected 3" in text
    assert "dlq: retention.ms is '604800000', expected '-1'" in text
    assert "server_metrics: cleanup.policy is 'compact', expected 'delete'" in text
    assert admin.create_calls == []
    assert admin.alter_calls == []


def test_inspect_skips_config_lookup_for_missing_topics() -> None:
    state = _compliant_state()
    del state["reports"]
    admin = _FakeAdmin(state)

    observations = topics.inspect_topics(admin)

    assert observations["reports"].exists is False
    assert observations["session_events"].exists is True
    assert admin.describe_calls == [[
        name for name in topics.TOPIC_SPECS_BY_NAME if name != "reports"
    ]]


def test_check_topic_reports_does_not_mutate() -> None:
    state = _compliant_state()
    del state["reports"]
    state["dlq"]["config"]["retention.ms"] = "604800000"
    admin = _FakeAdmin(state)

    reports = {report.topic: report for report in topics.check_topic_reports(admin)}

    assert reports["reports"].status == "failed"
    assert "missing" in reports["reports"].detail
    assert reports["dlq"].status == "failed"
    assert "retention.ms" in reports["dlq"].detail
    assert reports["session_events"].status == "ok"
    assert admin.create_calls == []
    assert admin.alter_calls == []
    assert admin.topics["dlq"]["config"]["retention.ms"] == "604800000"


def test_ensure_topics_creates_missing_and_reconciles_config() -> None:
    state = _compliant_state()
    del state["session_events"]
    state["purchases"]["config"]["retention.ms"] = "604800000"
    admin = _FakeAdmin(state)

    reports = {report.topic: report for report in topics.ensure_topics(admin)}

    assert reports["session_events"].status == "created"
    assert reports["purchases"].status == "updated"
    assert "retention.ms: 604800000 -> -1" in reports["purchases"].detail
    assert all(
        reports[name].status == "ok"
        for name in topics.SOURCE_TOPICS
        if name not in {"session_events", "purchases"}
    )
    assert reports["dlq"].status == "ok"

    assert len(admin.create_calls) == 1
    assert len(admin.create_calls[0]) == 1
    created = admin.create_calls[0][0]
    assert (created.topic, created.num_partitions, created.replication_factor) == (
        "session_events",
        3,
        1,
    )
    assert dict(created.config) == dict(topics.TOPIC_CONFIG)

    assert len(admin.alter_calls) == 1
    assert [resource.name for resource in admin.alter_calls[0]] == ["purchases"]
    entries = admin.alter_calls[0][0].incremental_configs
    assert {entry.name: entry.value for entry in entries} == {
        "retention.ms": "-1"
    }


def test_ensure_topics_is_idempotent() -> None:
    admin = _FakeAdmin(_compliant_state())

    reports = topics.ensure_topics(admin)

    assert all(report.status == "ok" for report in reports)
    assert admin.create_calls == []
    assert admin.alter_calls == []


def test_ensure_topics_fails_immutable_mismatch_without_altering() -> None:
    state = _compliant_state()
    state["match_events"]["replica_counts"] = [1, 1]
    state["gameplay_events"]["replica_counts"] = [1, 2, 1]
    state["dlq"]["config"]["retention.ms"] = "123"
    admin = _FakeAdmin(state)

    reports = {report.topic: report for report in topics.ensure_topics(admin)}

    assert reports["match_events"].status == "failed"
    assert "immutable mismatch" in reports["match_events"].detail
    assert "has 2 partitions, expected 3" in reports["match_events"].detail
    assert reports["gameplay_events"].status == "failed"
    assert "partition replica counts" in reports["gameplay_events"].detail
    assert reports["session_events"].status == "ok"
    assert reports["dlq"].status == "updated"
    assert [resource.name for resource in admin.alter_calls[0]] == ["dlq"]


def test_ensure_topics_reports_create_and_alter_failures() -> None:
    state = _compliant_state()
    del state["session_events"]
    state["purchases"]["config"]["retention.ms"] = "604800000"
    admin = _FakeAdmin(state)
    admin.create_errors["session_events"] = RuntimeError("create boom")
    admin.alter_errors["purchases"] = RuntimeError("alter boom")

    reports = {report.topic: report for report in topics.ensure_topics(admin)}

    assert reports["session_events"].status == "failed"
    assert "create boom" in reports["session_events"].detail
    assert reports["purchases"].status == "failed"
    assert "alter boom" in reports["purchases"].detail


def test_cli_check_mode_reports_failure_without_mutating(
    monkeypatch, capsys
) -> None:
    state = _compliant_state()
    del state["purchases"]
    admin = _FakeAdmin(state)
    monkeypatch.setattr(
        topics,
        "wait_for_admin",
        lambda bootstrap, wait_seconds=60.0: admin,
    )

    code = topics.main(["--check"])
    captured = capsys.readouterr()

    assert code == 1
    assert "purchases" in captured.out
    assert "make topics" in captured.err
    assert admin.create_calls == []
    assert admin.alter_calls == []


def test_cli_default_mode_creates_missing_topics(monkeypatch, capsys) -> None:
    state = _compliant_state()
    del state["dlq"]
    admin = _FakeAdmin(state)
    monkeypatch.setattr(
        topics,
        "wait_for_admin",
        lambda bootstrap, wait_seconds=60.0: admin,
    )

    code = topics.main([])
    captured = capsys.readouterr()

    assert code == 0
    assert "created" in captured.out
    assert "PASS: Kafka topic contract satisfied" in captured.out
    assert "dlq" in admin.topics
