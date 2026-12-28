#!/usr/bin/env python3
"""Create and validate the declared Kafka topic contract.

The local broker runs with topic auto-creation disabled. This script is the
single source of truth for the six event topics and the ``dlq`` topic: their
partition counts, replication factor and retention settings.

Normal mode creates missing topics and reconciles mutable topic configuration.
Existing topics with immutable mismatches (partition count or replication
factor) are reported as failures. ``--check`` validates without mutating.
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from confluent_kafka.admin import (  # noqa: E402
    AdminClient,
    AlterConfigOpType,
    ConfigEntry,
    ConfigResource,
    NewTopic,
    ResourceType,
)

from generators.contracts import (  # noqa: E402
    GAMEPLAY_TOPIC,
    MATCH_TOPIC,
    PURCHASES_TOPIC,
    REPORTS_TOPIC,
    SERVER_METRICS_TOPIC,
    SESSION_TOPIC,
)

SOURCE_TOPICS = (
    SESSION_TOPIC,
    MATCH_TOPIC,
    GAMEPLAY_TOPIC,
    PURCHASES_TOPIC,
    REPORTS_TOPIC,
    SERVER_METRICS_TOPIC,
)
DLQ_TOPIC = "dlq"
DEFAULT_BOOTSTRAP_SERVERS = "localhost:9094"
DEFAULT_ADMIN_TIMEOUT = 15.0
DEFAULT_WAIT_SECONDS = 60.0

# Unlimited local retention keeps historical replay timestamps from expiring
# (ADR 0002: Kafka record timestamp == ingest_time). Production retention
# should be finite and derived from the replay/backfill SLA.
TOPIC_CONFIG = {
    "cleanup.policy": "delete",
    "retention.bytes": "-1",
    "retention.ms": "-1",
}


@dataclass(frozen=True, slots=True)
class TopicSpec:
    """Declared Kafka topic topology and mutable configuration."""

    name: str
    partitions: int
    replication_factor: int
    config: Mapping[str, str]


TOPIC_SPECS: tuple[TopicSpec, ...] = tuple(
    TopicSpec(
        name=topic,
        partitions=3,
        replication_factor=1,
        config=dict(TOPIC_CONFIG),
    )
    for topic in SOURCE_TOPICS
) + (
    TopicSpec(
        name=DLQ_TOPIC,
        partitions=1,
        replication_factor=1,
        config=dict(TOPIC_CONFIG),
    ),
)
TOPIC_SPECS_BY_NAME = {spec.name: spec for spec in TOPIC_SPECS}


@dataclass(frozen=True, slots=True)
class TopicObservation:
    """Current cluster state for one declared topic."""

    spec: TopicSpec
    exists: bool
    partitions: int | None
    replica_counts: tuple[int, ...]
    config: Mapping[str, Any]
    error: str | None = None


@dataclass(frozen=True, slots=True)
class TopicReport:
    """Outcome for one topic after an ensure or check operation."""

    topic: str
    status: str
    detail: str = ""


def _format_config(config: Mapping[str, str]) -> str:
    return ", ".join(
        f"{key}={config[key]}" for key in sorted(config)
    )


def _describe_configs(
    admin: Any,
    topics: Sequence[str],
    *,
    timeout: float,
) -> dict[str, dict[str, Any]]:
    if not topics:
        return {}
    resources = [
        ConfigResource(ResourceType.TOPIC, topic) for topic in topics
    ]
    futures = admin.describe_configs(resources)
    configs: dict[str, dict[str, Any]] = {}
    for resource in resources:
        entries = futures[resource].result(timeout=timeout)
        configs[resource.name] = {
            entry.name: entry.value for entry in entries.values()
        }
    return configs


def inspect_topics(
    admin: Any,
    specs: Sequence[TopicSpec] = TOPIC_SPECS,
    *,
    timeout: float = DEFAULT_ADMIN_TIMEOUT,
) -> dict[str, TopicObservation]:
    """Read metadata and topic configs for every declared topic."""

    metadata = admin.list_topics(timeout=timeout)
    raw: dict[str, tuple[bool, int | None, tuple[int, ...], str | None]] = {}
    existing: list[str] = []
    for spec in specs:
        topic_meta = metadata.topics.get(spec.name)
        if topic_meta is None:
            raw[spec.name] = (False, None, (), None)
            continue
        error = getattr(topic_meta, "error", None)
        if error is not None:
            raw[spec.name] = (False, None, (), str(error))
            continue
        partitions = topic_meta.partitions or {}
        ordered = [partitions[key] for key in sorted(partitions)]
        replica_counts = tuple(len(partition.replicas) for partition in ordered)
        raw[spec.name] = (True, len(ordered), replica_counts, None)
        existing.append(spec.name)

    configs = _describe_configs(admin, existing, timeout=timeout)
    observations: dict[str, TopicObservation] = {}
    for spec in specs:
        exists, partitions, replica_counts, error = raw[spec.name]
        observations[spec.name] = TopicObservation(
            spec=spec,
            exists=exists,
            partitions=partitions,
            replica_counts=replica_counts,
            config=configs.get(spec.name, {}),
            error=error,
        )
    return observations


def _topic_issues(observation: TopicObservation, spec: TopicSpec) -> list[str]:
    issues: list[str] = []
    if not observation.exists:
        suffix = f" ({observation.error})" if observation.error else ""
        issues.append(
            f"missing{suffix}; expected {spec.partitions} partitions, "
            f"replication factor {spec.replication_factor}, "
            f"{_format_config(spec.config)}"
        )
        return issues

    if observation.partitions != spec.partitions:
        issues.append(
            f"has {observation.partitions} partitions, expected {spec.partitions}"
        )
    bad_replicas = sorted(
        {
            count
            for count in observation.replica_counts
            if count != spec.replication_factor
        }
    )
    if bad_replicas:
        actual = sorted(set(observation.replica_counts))
        issues.append(
            f"partition replica counts are {actual}, "
            f"expected {spec.replication_factor}"
        )
    for key in sorted(spec.config):
        expected = spec.config[key]
        raw = observation.config.get(key)
        actual = None if raw is None else str(raw)
        if actual != expected:
            shown = "<unset>" if actual is None else repr(actual)
            issues.append(f"{key} is {shown}, expected {expected!r}")
    return issues


def check_topic_contract(
    admin: Any,
    specs: Sequence[TopicSpec] = TOPIC_SPECS,
    *,
    timeout: float = DEFAULT_ADMIN_TIMEOUT,
) -> list[str]:
    """Return one message per contract violation, without mutating topics."""

    observations = inspect_topics(admin, specs, timeout=timeout)
    issues: list[str] = []
    for spec in specs:
        for issue in _topic_issues(observations[spec.name], spec):
            issues.append(f"{spec.name}: {issue}")
    return issues


def check_topic_reports(
    admin: Any,
    specs: Sequence[TopicSpec] = TOPIC_SPECS,
    *,
    timeout: float = DEFAULT_ADMIN_TIMEOUT,
) -> list[TopicReport]:
    """Return per-topic check reports for CLI display."""

    observations = inspect_topics(admin, specs, timeout=timeout)
    reports: list[TopicReport] = []
    for spec in specs:
        issues = _topic_issues(observations[spec.name], spec)
        if issues:
            reports.append(
                TopicReport(spec.name, "failed", "; ".join(issues))
            )
        else:
            reports.append(
                TopicReport(
                    spec.name,
                    "ok",
                    f"{spec.partitions} partitions, RF "
                    f"{spec.replication_factor}, config matches",
                )
            )
    return reports


def ensure_topics(
    admin: Any,
    specs: Sequence[TopicSpec] = TOPIC_SPECS,
    *,
    timeout: float = DEFAULT_ADMIN_TIMEOUT,
) -> list[TopicReport]:
    """Create missing topics and reconcile mutable topic configuration."""

    observations = inspect_topics(admin, specs, timeout=timeout)
    reports: dict[str, TopicReport] = {}

    missing = [spec for spec in specs if not observations[spec.name].exists]
    if missing:
        new_topics = [
            NewTopic(
                spec.name,
                num_partitions=spec.partitions,
                replication_factor=spec.replication_factor,
                config=dict(spec.config),
            )
            for spec in missing
        ]
        try:
            futures = admin.create_topics(new_topics)
        except Exception as exc:  # noqa: BLE001 - report per topic
            for spec in missing:
                reports[spec.name] = TopicReport(
                    spec.name, "failed", f"create failed: {exc}"
                )
        else:
            for spec in missing:
                future = futures[spec.name]
                try:
                    future.result(timeout=timeout)
                except Exception as exc:  # noqa: BLE001 - report per topic
                    reports[spec.name] = TopicReport(
                        spec.name, "failed", f"create failed: {exc}"
                    )
                else:
                    reports[spec.name] = TopicReport(
                        spec.name,
                        "created",
                        f"{spec.partitions} partitions, RF "
                        f"{spec.replication_factor}, "
                        f"{_format_config(spec.config)}",
                    )

    pending_updates: dict[str, tuple[str, list[ConfigEntry]]] = {}
    for spec in specs:
        if spec.name in reports:
            continue
        observation = observations[spec.name]
        topology_issues: list[str] = []
        if observation.partitions != spec.partitions:
            topology_issues.append(
                f"has {observation.partitions} partitions, "
                f"expected {spec.partitions}"
            )
        bad_replicas = sorted(
            {
                count
                for count in observation.replica_counts
                if count != spec.replication_factor
            }
        )
        if bad_replicas:
            actual = sorted(set(observation.replica_counts))
            topology_issues.append(
                f"partition replica counts are {actual}, "
                f"expected {spec.replication_factor}"
            )
        if topology_issues:
            reports[spec.name] = TopicReport(
                spec.name,
                "failed",
                "immutable mismatch: " + "; ".join(topology_issues),
            )
            continue

        changes: list[str] = []
        entries: list[ConfigEntry] = []
        for key in sorted(spec.config):
            desired = spec.config[key]
            raw = observation.config.get(key)
            actual = None if raw is None else str(raw)
            if actual == desired:
                continue
            shown = "<unset>" if actual is None else actual
            changes.append(f"{key}: {shown} -> {desired}")
            entries.append(
                ConfigEntry(
                    key,
                    desired,
                    incremental_operation=AlterConfigOpType.SET,
                )
            )
        if entries:
            pending_updates[spec.name] = ("; ".join(changes), entries)
        else:
            reports[spec.name] = TopicReport(
                spec.name,
                "ok",
                "topology and config match contract",
            )

    if pending_updates:
        resources = [
            ConfigResource(
                ResourceType.TOPIC,
                spec.name,
                incremental_configs=pending_updates[spec.name][1],
            )
            for spec in specs
            if spec.name in pending_updates
        ]
        try:
            futures = admin.incremental_alter_configs(resources)
        except Exception as exc:  # noqa: BLE001 - report per topic
            for resource in resources:
                reports[resource.name] = TopicReport(
                    resource.name, "failed", f"config update failed: {exc}"
                )
        else:
            for resource in resources:
                changes, _entries = pending_updates[resource.name]
                try:
                    futures[resource].result(timeout=timeout)
                except Exception as exc:  # noqa: BLE001 - report per topic
                    reports[resource.name] = TopicReport(
                        resource.name,
                        "failed",
                        f"config update failed: {exc}",
                    )
                else:
                    reports[resource.name] = TopicReport(
                        resource.name, "updated", f"set {changes}"
                    )

    return [reports[spec.name] for spec in specs]


def format_reports(reports: Sequence[TopicReport]) -> str:
    width = max([len("TOPIC")] + [len(report.topic) for report in reports])
    lines = [f"{'TOPIC':<{width}}  {'STATUS':<8}  DETAIL"]
    for report in reports:
        lines.append(
            f"{report.topic:<{width}}  {report.status:<8}  {report.detail}"
        )
    return "\n".join(lines)


def _load_dotenv(path: Path = ROOT / ".env") -> None:
    if not path.exists():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip("\"'"))


def wait_for_admin(
    bootstrap_servers: str,
    *,
    wait_seconds: float = DEFAULT_WAIT_SECONDS,
    request_timeout: float = 5.0,
) -> AdminClient:
    """Connect to Kafka, retrying until the broker responds or time runs out."""

    deadline = time.monotonic() + max(wait_seconds, 0.0)
    admin = AdminClient({"bootstrap.servers": bootstrap_servers, "log_level": 0})
    last_error: Exception | None = None
    while True:
        remaining = deadline - time.monotonic()
        try:
            admin.list_topics(timeout=max(min(request_timeout, remaining), 1.0))
            return admin
        except Exception as exc:  # noqa: BLE001 - retry until deadline
            last_error = exc
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeError(
                    f"Kafka broker at {bootstrap_servers} is not ready: "
                    f"{last_error}"
                ) from last_error
            time.sleep(min(1.0, remaining))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Create or validate the Kafka topic contract: the six event topics "
            "and the dlq topic. Use --check to validate without mutating."
        )
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=None,
        help=(
            "Kafka bootstrap servers (default: KAFKA_BOOTSTRAP_SERVERS or "
            f"{DEFAULT_BOOTSTRAP_SERVERS})"
        ),
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Validate topics without creating or modifying them.",
    )
    parser.add_argument(
        "--wait-seconds",
        type=float,
        default=DEFAULT_WAIT_SECONDS,
        help="How long to wait for the broker to become ready.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    _load_dotenv()
    args = build_parser().parse_args(argv)
    bootstrap = args.bootstrap_servers or os.environ.get(
        "KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP_SERVERS
    )
    try:
        admin = wait_for_admin(bootstrap, wait_seconds=args.wait_seconds)
        if args.check:
            reports = check_topic_reports(admin)
        else:
            reports = ensure_topics(admin)
    except Exception as exc:  # noqa: BLE001 - CLI boundary
        print(f"FAIL: {exc}", file=sys.stderr)
        return 1

    print(format_reports(reports))
    failed = [report for report in reports if report.status == "failed"]
    if failed:
        if args.check:
            print(
                f"FAIL: {len(failed)} topic(s) do not satisfy the contract; "
                "run `make topics` to create or repair them.",
                file=sys.stderr,
            )
        else:
            print(
                f"FAIL: {len(failed)} topic(s) could not be reconciled.",
                file=sys.stderr,
            )
        return 1
    print("PASS: Kafka topic contract satisfied")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
