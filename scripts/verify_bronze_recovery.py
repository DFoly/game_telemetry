#!/usr/bin/env python3
"""Step 4 end-to-end verification for the file-backfill Bronze path.

The run is intentionally destructive-looking but non-destructive: it refuses
to proceed unless Bronze, checkpoints and source topics are empty. It then:

1. generates and validates a deterministic file dump;
2. replays the dump into Kafka;
3. starts Bronze ingestion with a small batch cap and long trigger interval;
4. hard-kills the Spark driver after every topic commits at least one partial
   micro-batch but while expected records remain unprocessed;
5. restarts the same checkpoint with ``ONCE=1`` to drain the backlog;
6. reconciles Bronze counts, raw-record checksums, Kafka offset coverage, DLQ
   emptiness and checkpoint lineage against the dump.

Run with ``make verify-bronze``.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from botocore.exceptions import ClientError  # noqa: E402
from confluent_kafka import Consumer, TopicPartition  # noqa: E402
from confluent_kafka.admin import (  # noqa: E402
    AdminClient,
    AlterConfigOpType,
    ConfigEntry,
    ConfigResource,
    NewTopic,
    ResourceType,
)

from generators.backfill import (  # noqa: E402
    backfill_summary,
    read_backfill_dump,
    validate_backfill_dump,
)
from generators.config import load_config  # noqa: E402
from spark.reconciliation import (  # noqa: E402
    EXPECTED_TOPICS,
    ExpectedTopic,
    compare_table,
    empty_expectations,
    expected_from_dump_lines,
    results_from_json,
    validate_partition_coverage,
)

DEFAULT_SCENARIO = ROOT / "generators" / "scenarios" / "verify_step4.yaml"
DEFAULT_WORK_DIR = ROOT / "data" / "verify" / "step4"
DLQ_TOPIC = "dlq"
STREAM_APP_NAME = "bronze-ingestion-all"
SPARK_PACKAGES = (
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4,"
    "io.delta:delta-spark_2.13:4.3.0,"
    "org.apache.hadoop:hadoop-aws:3.4.1"
)
STREAM_ID_FILE = "_bronze_stream_id"


class VerificationError(RuntimeError):
    """A verification precondition or assertion failed."""


def _log(message: str) -> None:
    print(message, flush=True)


def _load_dotenv(path: Path = ROOT / ".env") -> None:
    if not path.exists():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip("\"'"))


def _run(
    command: Sequence[str],
    *,
    cwd: Path = ROOT,
    env: Mapping[str, str] | None = None,
    timeout: float | None = None,
    check: bool = True,
    capture_output: bool = True,
) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        list(command),
        cwd=cwd,
        env=None if env is None else dict(env),
        text=True,
        capture_output=capture_output,
        timeout=timeout,
        check=False,
    )
    if check and result.returncode != 0:
        output = (result.stdout or "") + (result.stderr or "")
        raise VerificationError(
            f"command failed ({result.returncode}): {' '.join(command)}\n"
            f"{output[-4000:]}"
        )
    return result


def _tail(path: Path, *, lines: int = 60) -> str:
    if not path.exists():
        return f"(missing log {path})"
    content = path.read_text(encoding="utf-8", errors="replace").splitlines()
    return "\n".join(content[-lines:])


def _s3_client():
    import boto3
    from botocore.client import Config

    endpoint = os.environ.get("MINIO_ENDPOINT", "http://localhost:9000")
    user = os.environ.get("MINIO_ROOT_USER", "minioadmin")
    password = os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin123")
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=user,
        aws_secret_access_key=password,
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
        ),
        region_name="us-east-1",
    )


def _bootstrap_servers(args: argparse.Namespace) -> str:
    return args.bootstrap_servers or os.environ.get(
        "KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"
    )


def _require_services() -> None:
    result = _run(
        [
            "docker",
            "inspect",
            "-f",
            "{{.State.Running}}",
            "kafka",
            "minio",
            "spark-master",
            "spark-worker",
        ],
        check=False,
    )
    if result.returncode != 0:
        raise VerificationError(
            "required containers are not available; start them with "
            f"`make up-core`\n{result.stderr[-2000:]}"
        )
    states = result.stdout.splitlines()
    if len(states) != 4 or any(state.strip() != "true" for state in states):
        raise VerificationError(
            "kafka, minio, spark-master and spark-worker must all be running"
        )
    baked = _run(
        [
            "docker",
            "exec",
            "spark-master",
            "test",
            "-f",
            "/opt/app/spark/reconciliation.py",
            "-a",
            "-f",
            "/opt/app/spark/verification/run_reconciliation.py",
        ],
        check=False,
    )
    if baked.returncode != 0:
        raise VerificationError(
            "the Spark image does not contain the reconciliation job; "
            "rebuild it with `make up-core`"
        )


def _bucket_names(s3) -> set[str]:
    return {bucket["Name"] for bucket in s3.list_buckets().get("Buckets", [])}


def _prefix_has_objects(s3, bucket: str, prefix: str) -> bool:
    response = s3.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
    return int(response.get("KeyCount", 0)) > 0


def _state_issues(s3, bootstrap: str) -> list[str]:
    issues: list[str] = []
    buckets = _bucket_names(s3)

    if "bronze" in buckets:
        prefixes = [f"{topic}/" for topic in EXPECTED_TOPICS]
        prefixes.append("_dlq/")
        for prefix in prefixes:
            if _prefix_has_objects(s3, "bronze", prefix):
                issues.append(f"s3a://bronze/{prefix} is not empty")
    if "checkpoints" in buckets and _prefix_has_objects(
        s3, "checkpoints", "bronze/"
    ):
        issues.append("s3a://checkpoints/bronze is not empty")

    ranges = _topic_ranges(bootstrap, [*EXPECTED_TOPICS, DLQ_TOPIC])
    for topic, partitions in ranges.items():
        for partition, (low, high) in sorted(partitions.items()):
            if low != 0 or high != 0:
                issues.append(
                    f"Kafka topic {topic}[{partition}] is not fresh "
                    f"(offsets {low}..{high})"
                )
                break
    return issues


def _configure_source_topics(bootstrap: str) -> None:
    """Keep replayed historical timestamps from expiring in Kafka.

    Replay preserves each event's original ``ingest_time`` as the Kafka record
    timestamp (ADR 0002). The verification fixture is a historical dump, so the
    broker's default seven-day retention would otherwise delete the replayed
    records before Bronze can read them. Configure unlimited retention on the
    six freshly checked (empty) source topics before replaying.
    """

    ranges = _topic_ranges(bootstrap, EXPECTED_TOPICS)
    existing = [topic for topic in EXPECTED_TOPICS if ranges.get(topic)]
    missing = [topic for topic in EXPECTED_TOPICS if not ranges.get(topic)]
    config = {"retention.ms": "-1", "retention.bytes": "-1"}
    admin = AdminClient({"bootstrap.servers": bootstrap})
    pending: dict[str, Any] = {}
    if missing:
        created = admin.create_topics(
            [
                NewTopic(
                    topic,
                    num_partitions=1,
                    replication_factor=1,
                    config=config,
                )
                for topic in missing
            ]
        )
        pending.update(created)
    if existing:
        altered = admin.incremental_alter_configs(
            [
                ConfigResource(
                    ResourceType.TOPIC,
                    topic,
                    incremental_configs=[
                        ConfigEntry(
                            name,
                            value,
                            incremental_operation=AlterConfigOpType.SET,
                        )
                        for name, value in config.items()
                    ],
                )
                for topic in existing
            ]
        )
        for resource, future in altered.items():
            name = getattr(resource, "name", str(resource))
            pending[name] = future
    for topic, future in pending.items():
        try:
            future.result(timeout=30)
        except Exception as exc:
            raise VerificationError(
                f"could not configure source topic {topic}: {exc}"
            ) from exc


def _ensure_buckets(s3) -> None:
    for bucket in ("bronze", "checkpoints"):
        try:
            s3.create_bucket(Bucket=bucket)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code")
            if code not in {"BucketAlreadyOwnedByYou", "BucketAlreadyExists"}:
                raise


def _topic_ranges(
    bootstrap: str,
    topics: Sequence[str],
) -> dict[str, dict[int, tuple[int, int]]]:
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"bronze-verify-metadata-{uuid.uuid4()}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "socket.timeout.ms": 10_000,
        }
    )
    try:
        metadata = consumer.list_topics(timeout=15)
        ranges: dict[str, dict[int, tuple[int, int]]] = {}
        for topic in topics:
            topic_meta = metadata.topics.get(topic)
            if topic_meta is None or topic_meta.error is not None:
                ranges[topic] = {}
                continue
            partitions: dict[int, tuple[int, int]] = {}
            for partition in topic_meta.partitions:
                watermark_tp = TopicPartition(topic, int(partition))
                low, high = consumer.get_watermark_offsets(
                    watermark_tp, timeout=15, cached=False
                )
                partitions[int(partition)] = (int(low), int(high))
            ranges[topic] = partitions
        return ranges
    finally:
        consumer.close()


def _read_stream_ids(s3, topics: Sequence[str]) -> dict[str, str]:
    identifiers: dict[str, str] = {}
    for topic in topics:
        key = f"bronze/{topic}/{STREAM_ID_FILE}"
        response = s3.get_object(Bucket="checkpoints", Key=key)
        body = response["Body"].read()
        if len(body) < 2:
            raise VerificationError(f"invalid stream identity file {key}")
        length = int.from_bytes(body[:2], "big")
        if len(body) < 2 + length:
            raise VerificationError(f"truncated stream identity file {key}")
        identifiers[topic] = body[2 : 2 + length].decode("utf-8").strip()
    return identifiers


def _wait_for_stream_ids(
    s3,
    topics: Sequence[str],
    *,
    process: subprocess.Popen[str],
    timeout: float,
) -> dict[str, str]:
    deadline = time.monotonic() + timeout
    last_error = ""
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise VerificationError(
                f"stream exited before creating checkpoints (code {process.returncode})"
            )
        try:
            return _read_stream_ids(s3, topics)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code")
            if code not in {"NoSuchKey", "404", "NotFound"}:
                raise
            last_error = str(exc)
        time.sleep(0.25)
    raise VerificationError(
        "timed out waiting for checkpoint stream identities"
        + (f": {last_error}" if last_error else "")
    )


def _table_identities(
    s3, topics: Sequence[str]
) -> dict[str, tuple[str, str]]:
    """Read the Delta table ID and schema for every Bronze and DLQ table."""

    identities: dict[str, tuple[str, str]] = {}
    for topic in topics:
        for label, prefix in (
            ("bronze", topic),
            ("dlq", f"_dlq/{topic}"),
        ):
            key = f"{prefix}/_delta_log/00000000000000000000.json"
            body = s3.get_object(Bucket="bronze", Key=key)["Body"].read()
            identity: tuple[str, str] | None = None
            for raw_line in body.splitlines():
                line = raw_line.strip()
                if not line:
                    continue
                try:
                    action = json.loads(line)
                except json.JSONDecodeError:
                    continue
                metadata = action.get("metaData")
                if isinstance(metadata, dict):
                    identity = (
                        str(metadata.get("id")),
                        str(metadata.get("schemaString")),
                    )
                    break
            if identity is None:
                raise VerificationError(
                    f"table {prefix}: version 0 log has no metadata action"
                )
            identities[f"{label}/{topic}"] = identity
    return identities


def _delta_added_records(s3, topic: str) -> int:
    """Count data rows committed to a Bronze Delta table from add actions."""

    prefix = f"{topic}/_delta_log/"
    total = 0
    continuation: str | None = None
    while True:
        kwargs: dict[str, Any] = {"Bucket": "bronze", "Prefix": prefix}
        if continuation:
            kwargs["ContinuationToken"] = continuation
        response = s3.list_objects_v2(**kwargs)
        for item in response.get("Contents", []):
            key = item["Key"]
            if not key.endswith(".json"):
                continue
            body = s3.get_object(Bucket="bronze", Key=key)["Body"].read()
            for raw_line in body.splitlines():
                line = raw_line.strip()
                if not line:
                    continue
                try:
                    action = json.loads(line)
                except json.JSONDecodeError:
                    continue
                add = action.get("add")
                if not isinstance(add, dict):
                    continue
                stats = add.get("stats")
                try:
                    parsed = json.loads(stats) if isinstance(stats, str) else {}
                except json.JSONDecodeError:
                    parsed = {}
                if "numRecords" in parsed:
                    total += int(parsed["numRecords"])
                else:
                    total += 1
        if not response.get("IsTruncated"):
            break
        continuation = response.get("NextContinuationToken")
    return total


def _wait_for_partial_commits(
    s3,
    topics: Sequence[str],
    expected: Mapping[str, ExpectedTopic],
    *,
    process: subprocess.Popen[str],
    timeout: float,
) -> dict[str, int]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise VerificationError(
                "stream exited before any partial batch could be observed "
                f"(code {process.returncode})"
            )
        added = {
            topic: _delta_added_records(s3, topic) for topic in topics
        }
        complete = [
            topic
            for topic in topics
            if added[topic] >= expected[topic].count
        ]
        if complete:
            raise VerificationError(
                "stream committed the full expected input before it could be "
                f"killed mid-run: {', '.join(complete)}"
            )
        if all(added[topic] > 0 for topic in topics):
            return added
        time.sleep(0.25)
    raise VerificationError(
        "timed out waiting for a partial Bronze data commit for every topic"
    )


def _kill_stream_driver() -> None:
    killed = _run(
        [
            "docker",
            "exec",
            "spark-master",
            "pkill",
            "-9",
            "-f",
            "[r]un_bronze.py",
        ],
        check=False,
    )
    if killed.returncode != 0:
        raise VerificationError(
            "could not find a running spark driver to hard-kill"
        )
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        alive = _run(
            [
                "docker",
                "exec",
                "spark-master",
                "pgrep",
                "-f",
                "[r]un_bronze.py",
            ],
            check=False,
        )
        if alive.returncode != 0:
            break
        time.sleep(0.25)
    else:
        raise VerificationError("Spark driver process is still alive after SIGKILL")


def _wait_for_spark_app_to_clear(timeout: float = 60.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(
                "http://localhost:8090/json/", timeout=2
            ) as response:
                payload = json.load(response)
        except (OSError, urllib.error.URLError, json.JSONDecodeError):
            return
        active = [
            app
            for app in payload.get("activeapps", [])
            if app.get("name") == STREAM_APP_NAME
        ]
        if not active:
            return
        time.sleep(0.5)


def _stream_env(
    *,
    once: bool,
    max_offsets: str | None = None,
    trigger_interval: str | None = None,
) -> dict[str, str]:
    env = os.environ.copy()
    env["TOPIC"] = ""
    env["ONCE"] = "1" if once else "0"
    if max_offsets is None:
        env.pop("MAX_OFFSETS_PER_TRIGGER", None)
    else:
        env["MAX_OFFSETS_PER_TRIGGER"] = max_offsets
    if trigger_interval is None:
        env.pop("TRIGGER_INTERVAL", None)
    else:
        env["TRIGGER_INTERVAL"] = trigger_interval
    return env


def _start_stream(
    log_path: Path, env: Mapping[str, str]
) -> tuple[subprocess.Popen[str], Any]:
    log_file = log_path.open("w", encoding="utf-8")
    process = subprocess.Popen(
        ["bash", "scripts/stream_bronze.sh"],
        cwd=ROOT,
        env=dict(env),
        stdout=log_file,
        stderr=subprocess.STDOUT,
        text=True,
    )
    return process, log_file


def _run_stream_once(log_path: Path, timeout: float) -> None:
    with log_path.open("w", encoding="utf-8") as log_file:
        try:
            result = subprocess.run(
                ["bash", "scripts/stream_bronze.sh"],
                cwd=ROOT,
                env=_stream_env(once=True),
                stdout=log_file,
                stderr=subprocess.STDOUT,
                text=True,
                timeout=timeout,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise VerificationError(
                f"restarted stream timed out after {timeout}s; log: {log_path}"
            ) from exc
    if result.returncode != 0:
        raise VerificationError(
            f"restarted stream failed with code {result.returncode}; "
            f"log: {log_path}\n{_tail(log_path)}"
        )


def _spark_verification_command() -> list[str]:
    return [
        "docker",
        "exec",
        "spark-master",
        "/opt/spark/bin/spark-submit",
        "--master",
        "spark://spark-master:7077",
        "--packages",
        SPARK_PACKAGES,
        "--conf",
        "spark.jars.ivy=/ivy",
        "--conf",
        "spark.driver.host=spark-master",
        "--conf",
        "spark.cores.max=2",
        "--conf",
        "spark.executor.cores=1",
        "--conf",
        "spark.executor.memory=1g",
        "--conf",
        "spark.sql.shuffle.partitions=4",
        "--conf",
        "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
        "--conf",
        "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "--conf",
        "spark.hadoop.fs.s3a.endpoint=http://minio:9000",
        "--conf",
        f"spark.hadoop.fs.s3a.access.key={os.environ.get('MINIO_ROOT_USER', 'minioadmin')}",
        "--conf",
        f"spark.hadoop.fs.s3a.secret.key={os.environ.get('MINIO_ROOT_PASSWORD', 'minioadmin123')}",
        "--conf",
        "spark.hadoop.fs.s3a.path.style.access=true",
        "--conf",
        "spark.hadoop.fs.s3a.connection.ssl.enabled=false",
        "--conf",
        "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem",
        "/opt/app/spark/verification/run_reconciliation.py",
    ]


def _collect_spark_results(timeout: float) -> dict[str, Any]:
    result = _run(
        _spark_verification_command(),
        timeout=timeout,
        check=False,
    )
    output = (result.stdout or "") + (result.stderr or "")
    marker = "BRONZE_RECONCILIATION_JSON="
    payloads = [
        line.split(marker, 1)[1]
        for line in output.splitlines()
        if marker in line
    ]
    if result.returncode != 0 or not payloads:
        raise VerificationError(
            f"Spark reconciliation failed with code {result.returncode}\n"
            f"{output[-5000:]}"
        )
    try:
        return json.loads(payloads[-1])
    except json.JSONDecodeError as exc:
        raise VerificationError(
            f"could not parse Spark reconciliation output: {exc}"
        ) from exc


def _remove_actions(s3, topic: str) -> int:
    prefix = f"{topic}/_delta_log/"
    continuation: str | None = None
    removes = 0
    while True:
        kwargs: dict[str, Any] = {"Bucket": "bronze", "Prefix": prefix}
        if continuation:
            kwargs["ContinuationToken"] = continuation
        response = s3.list_objects_v2(**kwargs)
        for item in response.get("Contents", []):
            key = item["Key"]
            if not key.endswith(".json"):
                continue
            body = s3.get_object(Bucket="bronze", Key=key)["Body"].read()
            for raw_line in body.splitlines():
                line = raw_line.strip()
                if not line:
                    continue
                try:
                    action = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if "remove" in action:
                    removes += 1
        if not response.get("IsTruncated"):
            break
        continuation = response.get("NextContinuationToken")
    return removes


def _expected_total(
    expected: Mapping[str, ExpectedTopic],
) -> int:
    return sum(item.count for item in expected.values())


def _format_failure(title: str, errors: Sequence[str]) -> VerificationError:
    lines = [title]
    lines.extend(f"  - {error}" for error in errors)
    return VerificationError("\n".join(lines))


def run(args: argparse.Namespace) -> None:
    _load_dotenv()
    bootstrap = _bootstrap_servers(args)
    scenario = Path(args.config).resolve()
    work_dir = Path(args.work_dir).resolve()
    if work_dir == ROOT or work_dir == ROOT.parent or work_dir == Path("/"):
        raise VerificationError(f"unsafe work directory: {work_dir}")

    work_dir.mkdir(parents=True, exist_ok=True)
    dump_dir = work_dir / "dump"
    if dump_dir.exists():
        shutil.rmtree(dump_dir)

    _log("Step 4: checking local stack and fresh verification state")
    _require_services()
    s3 = _s3_client()
    issues = _state_issues(s3, bootstrap)
    if issues:
        details = "\n".join(f"  - {issue}" for issue in issues)
        raise VerificationError(
            "verification requires empty Bronze/checkpoints and source topics:\n"
            f"{details}\n"
            "Reset the local stack with `make nuke && make up-core`."
        )
    _ensure_buckets(s3)
    _log(f"  fresh state confirmed; work directory: {work_dir}")

    config = load_config(scenario)
    if config.delivery.malformed_probability != 0:
        raise VerificationError(
            "Step 4 fixture must disable malformed_probability so every dump "
            "line is replayable"
        )
    if config.delivery.schema_change_probability != 0:
        raise VerificationError(
            "Step 4 fixture must disable schema_change_probability so every dump "
            "line is replayable"
        )
    if config.delivery.duplicate_probability <= 0:
        raise VerificationError(
            "Step 4 fixture must enable duplicate_probability to exercise "
            "source duplicates"
        )

    _log("Step 4: generating and validating the deterministic file dump")
    simulate_env = os.environ.copy()
    simulate_env["PYTHONPATH"] = str(ROOT) + os.pathsep + simulate_env.get(
        "PYTHONPATH", ""
    )
    _run(
        [
            sys.executable,
            "-m",
            "generators",
            "simulate",
            "--config",
            str(scenario),
            "--sink",
            "file",
            "--output-dir",
            str(dump_dir),
            "--run-id",
            "verify-step4",
        ],
        env=simulate_env,
    )
    _run(
        [
            sys.executable,
            "-m",
            "generators",
            "validate-dump",
            "--input-dir",
            str(dump_dir),
            "--config",
            str(scenario),
        ],
        env=simulate_env,
    )

    dump = read_backfill_dump(dump_dir, config)
    if dump.errors:
        raise VerificationError("dump errors: " + "; ".join(dump.errors))
    summary = backfill_summary(dump)
    if summary.malformed or summary.schema_changed or summary.invalid:
        raise VerificationError(
            "dump contains unreplayable lines "
            f"(malformed={summary.malformed}, "
            f"schema_changed={summary.schema_changed}, invalid={summary.invalid})"
        )
    if summary.duplicates <= 0:
        raise VerificationError("fixture dump contains no source duplicates")
    validation_errors = validate_backfill_dump(dump, config)
    if validation_errors:
        raise _format_failure("dump validation failed", validation_errors)

    expected = expected_from_dump_lines(dump.lines)
    missing_topics = set(EXPECTED_TOPICS) - set(expected)
    if missing_topics:
        raise VerificationError(
            f"fixture dump did not cover topics: {sorted(missing_topics)}"
        )
    batch_cap = args.partial_max_offsets
    too_small = [
        f"{topic} ({expected[topic].count})"
        for topic in EXPECTED_TOPICS
        if expected[topic].count <= batch_cap
    ]
    if too_small:
        raise VerificationError(
            "fixture must have more than the partial batch cap records per "
            f"topic (cap={batch_cap}): {', '.join(too_small)}"
        )
    _log(
        f"  dump: {summary.files} files, {summary.records} records, "
        f"{summary.duplicates} source duplicates, "
        f"checksummed total {_expected_total(expected)}"
    )

    _log("Step 4: replaying the dump into Kafka")
    _configure_source_topics(bootstrap)
    replay = _run(
        [
            sys.executable,
            "-m",
            "generators",
            "replay-dump",
            "--input-dir",
            str(dump_dir),
            "--config",
            str(scenario),
            "--bootstrap-servers",
            bootstrap,
        ],
        env=simulate_env,
    )
    if "PASS: replayed" not in replay.stdout:
        raise VerificationError(
            f"unexpected replay-dump output:\n{replay.stdout}"
        )
    broker_ranges = _topic_ranges(bootstrap, EXPECTED_TOPICS)
    replay_errors: list[str] = []
    for topic in EXPECTED_TOPICS:
        partitions = broker_ranges.get(topic, {})
        total = sum(high - low for low, high in partitions.values())
        if total != expected[topic].count:
            replay_errors.append(
                f"{topic}: Kafka contains {total} records, "
                f"expected {expected[topic].count}"
            )
        for partition, (low, _high) in partitions.items():
            if low != 0:
                replay_errors.append(
                    f"{topic}[{partition}]: earliest offset is {low}, expected 0"
                )
    if replay_errors:
        raise _format_failure("Kafka replay accounting failed", replay_errors)
    _log(f"  replay complete: {sum(expected[t].count for t in EXPECTED_TOPICS)} records")

    _log("Step 4: starting ingestion and waiting for partial micro-batches")
    partial_log = work_dir / "stream-partial.log"
    process: subprocess.Popen[str] | None = None
    log_file: Any | None = None
    table_identities_before: dict[str, tuple[str, str]] | None = None
    try:
        process, log_file = _start_stream(
            partial_log,
            _stream_env(
                once=False,
                max_offsets=str(batch_cap),
                trigger_interval=args.partial_trigger_interval,
            ),
        )
        stream_ids_before = _wait_for_stream_ids(
            s3,
            EXPECTED_TOPICS,
            process=process,
            timeout=args.startup_timeout,
        )
        partial_rows = _wait_for_partial_commits(
            s3,
            EXPECTED_TOPICS,
            expected,
            process=process,
            timeout=args.startup_timeout,
        )
        _log(
            "  partial data commits observed: "
            + ", ".join(
                f"{topic}={partial_rows[topic]} rows"
                for topic in EXPECTED_TOPICS
            )
        )
        table_identities_before = _table_identities(s3, EXPECTED_TOPICS)

        _log("Step 4: hard-killing the Spark driver mid-run")
        _kill_stream_driver()
        try:
            exit_code = process.wait(timeout=30)
        except subprocess.TimeoutExpired as exc:
            process.terminate()
            raise VerificationError(
                "stream wrapper did not exit after driver SIGKILL"
            ) from exc
        if exit_code == 0:
            raise VerificationError(
                "stream exited cleanly instead of being killed mid-run"
            )
        _wait_for_spark_app_to_clear()
        _log(f"  driver killed (wrapper exit code {exit_code})")
    finally:
        if log_file is not None and not log_file.closed:
            log_file.close()
        if process is not None and process.poll() is None:
            try:
                _kill_stream_driver()
            except VerificationError:
                pass
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()

    _log("Step 4: restarting the same checkpoints to drain the backlog")
    drain_log = work_dir / "stream-drain.log"
    _run_stream_once(drain_log, timeout=args.drain_timeout)
    stream_ids_after = _read_stream_ids(s3, EXPECTED_TOPICS)
    _log("  catch-up run completed")

    _log("Step 4: reconciling Bronze, DLQ, offsets and lineage")
    raw_results = _collect_spark_results(timeout=args.drain_timeout)
    results = results_from_json(raw_results)
    errors: list[str] = []

    errors.extend(compare_table(expected, results.bronze, table="bronze"))
    errors.extend(
        validate_partition_coverage(
            results.bronze,
            broker_ranges,
            topics=EXPECTED_TOPICS,
        )
    )
    if not results.dlq:
        errors.append("dlq: no table results returned")
    errors.extend(
        compare_table(empty_expectations(), results.dlq, table="dlq")
    )

    dlq_after = _topic_ranges(bootstrap, [DLQ_TOPIC]).get(DLQ_TOPIC, {})
    dlq_messages = sum(high - low for low, high in dlq_after.values())
    if dlq_messages:
        errors.append(f"Kafka dlq contains {dlq_messages} unexpected records")

    before_ranges = _topic_ranges(bootstrap, EXPECTED_TOPICS)
    if before_ranges != broker_ranges:
        errors.append("source topic offsets changed during stream verification")

    if stream_ids_before != stream_ids_after:
        errors.append(
            "checkpoint stream lineage changed across restart: "
            f"{stream_ids_before} -> {stream_ids_after}"
        )

    table_identities_after = _table_identities(s3, EXPECTED_TOPICS)
    if table_identities_before != table_identities_after:
        errors.append(
            "Bronze/DLQ table identity or schema changed across restart: "
            f"{table_identities_before} -> {table_identities_after}"
        )

    for topic in EXPECTED_TOPICS:
        removes = _remove_actions(s3, topic)
        if removes:
            errors.append(
                f"bronze {topic}: Delta log contains {removes} remove actions"
            )

    if errors:
        raise _format_failure("Bronze reconciliation failed", errors)

    for topic in EXPECTED_TOPICS:
        item = expected[topic]
        actual = results.bronze[topic]
        partitions = ",".join(
            f"{partition}:{stats.count}"
            for partition, stats in sorted(actual.partitions.items())
        )
        _log(
            f"  {topic}: {actual.count} rows, "
            f"{item.duplicate_event_ids} source duplicates, "
            f"partitions[{partitions}], checksum {actual.checksum}"
        )
    _log("  DLQ Delta tables and Kafka dlq: empty")
    _log("  stream lineage and table identities unchanged across kill/restart")
    _log(
        f"PASS: Step 4 Bronze recovery matched {_expected_total(expected)} "
        "replayed records with no loss or retry duplicates"
    )
    _log(f"Logs and dump kept under {work_dir}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Verify the file-dump -> Kafka replay -> Bronze path and recovery "
            "after a hard stream kill."
        )
    )
    parser.add_argument("--config", default=str(DEFAULT_SCENARIO))
    parser.add_argument("--work-dir", default=str(DEFAULT_WORK_DIR))
    parser.add_argument(
        "--bootstrap-servers",
        default=None,
        help="host Kafka bootstrap servers (default: KAFKA_BOOTSTRAP_SERVERS)",
    )
    parser.add_argument(
        "--partial-max-offsets",
        type=int,
        default=10,
        help="micro-batch cap used to force deterministic partial progress",
    )
    parser.add_argument(
        "--partial-trigger-interval",
        default="2 minutes",
        help="trigger interval used while waiting for the partial commit",
    )
    parser.add_argument("--startup-timeout", type=float, default=300.0)
    parser.add_argument("--drain-timeout", type=float, default=900.0)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        run(args)
    except VerificationError as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("FAIL: interrupted", file=sys.stderr)
        return 130
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
