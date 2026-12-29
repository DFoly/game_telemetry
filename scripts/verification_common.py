"""Shared helpers for host-side end-to-end verification scripts."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from botocore.exceptions import ClientError
from confluent_kafka import Consumer, TopicPartition

from scripts.common import (
    DEFAULT_BOOTSTRAP_SERVERS,
    ROOT,
    load_dotenv,
)
from scripts.manage_topics import DLQ_TOPIC, check_topic_contract
from spark.reconciliation import EXPECTED_TOPICS

DEFAULT_CORE_CONTAINERS = ("kafka", "minio", "spark-master", "spark-worker")


class VerificationError(RuntimeError):
    """A verification precondition or assertion failed."""


def log(message: str) -> None:
    print(message, flush=True)


def format_failure(title: str, errors: Sequence[str]) -> VerificationError:
    lines = [title]
    lines.extend(f"  - {error}" for error in errors)
    return VerificationError("\n".join(lines))


def run_command(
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


def tail(path: Path, *, lines: int = 60) -> str:
    if not path.exists():
        return f"(missing log {path})"
    content = path.read_text(encoding="utf-8", errors="replace").splitlines()
    return "\n".join(content[-lines:])


def bootstrap_servers(args: argparse.Namespace) -> str:
    return args.bootstrap_servers or os.environ.get(
        "KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP_SERVERS
    )


def s3_client():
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


def bucket_names(s3) -> set[str]:
    return {bucket["Name"] for bucket in s3.list_buckets().get("Buckets", [])}


def prefix_has_objects(s3, bucket: str, prefix: str) -> bool:
    response = s3.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
    return int(response.get("KeyCount", 0)) > 0


def ensure_buckets(s3, buckets: Sequence[str]) -> None:
    for bucket in buckets:
        try:
            s3.create_bucket(Bucket=bucket)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code")
            if code not in {"BucketAlreadyOwnedByYou", "BucketAlreadyExists"}:
                raise


def topic_ranges(
    bootstrap: str,
    topics: Sequence[str],
) -> dict[str, dict[int, tuple[int, int]]]:
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"telemetry-verify-metadata-{uuid.uuid4()}",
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


def topic_contract_issues(bootstrap: str) -> list[str]:
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": bootstrap})
    return check_topic_contract(admin)


def require_topic_contract(
    bootstrap: str,
    *,
    issue_checker: Callable[[str], list[str]] = topic_contract_issues,
) -> None:
    issues = issue_checker(bootstrap)
    if issues:
        details = "\n".join(f"  - {issue}" for issue in issues)
        raise VerificationError(
            "Kafka topics do not satisfy the declared contract:\n"
            f"{details}\n"
            "Run `make topics` to create or repair the topics, then retry."
        )


def require_spark_files(
    paths: Sequence[str],
    *,
    message: str,
    runner: Callable[..., subprocess.CompletedProcess[str]] = run_command,
) -> None:
    command = ["docker", "exec", "spark-master", "test"]
    for index, path in enumerate(paths):
        if index:
            command.append("-a")
        command.extend(["-f", path])
    result = runner(command, check=False)
    if result.returncode != 0:
        raise VerificationError(message)


def require_services(
    containers: Sequence[str] = DEFAULT_CORE_CONTAINERS,
    *,
    spark_files: Sequence[str] = (),
    spark_message: str = "",
) -> None:
    result = run_command(
        ["docker", "inspect", "-f", "{{.State.Running}}", *containers],
        check=False,
    )
    if result.returncode != 0:
        raise VerificationError(
            "required containers are not available; start them with "
            f"`make up-core`\n{result.stderr[-2000:]}"
        )
    states = result.stdout.splitlines()
    if len(states) != len(containers) or any(
        state.strip() != "true" for state in states
    ):
        raise VerificationError(
            ", ".join(containers) + " must all be running"
        )
    if spark_files:
        require_spark_files(spark_files, message=spark_message)


def stream_env(
    *,
    once: bool,
    values: Mapping[str, str | None],
) -> dict[str, str]:
    env = os.environ.copy()
    env["TOPIC"] = ""
    env["ONCE"] = "1" if once else "0"
    for key, value in values.items():
        if value is None:
            env.pop(key, None)
        else:
            env[key] = value
    return env


def simulation_env() -> dict[str, str]:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")
    return env


def run_logged_script(
    script: str,
    log_path: Path,
    *,
    env: Mapping[str, str],
    timeout: float,
    label: str | None = None,
) -> None:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    label = label or script
    with log_path.open("w", encoding="utf-8") as log_file:
        try:
            result = subprocess.run(
                ["bash", script],
                cwd=ROOT,
                env=dict(env),
                stdout=log_file,
                stderr=subprocess.STDOUT,
                text=True,
                timeout=timeout,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise VerificationError(
                f"{label} timed out after {timeout}s; log: {log_path}"
            ) from exc
    if result.returncode != 0:
        raise VerificationError(
            f"{label} failed with code {result.returncode}; "
            f"log: {log_path}\n{tail(log_path)}"
        )


def spark_job_command(app_path: str, *args: str) -> list[str]:
    return ["bash", str(ROOT / "scripts" / "spark_submit.sh"), app_path, *args]


def parse_marker_json(
    output: str, *, marker: str, label: str
) -> dict[str, Any]:
    payloads = [
        line.split(marker, 1)[1]
        for line in output.splitlines()
        if marker in line
    ]
    if not payloads:
        raise VerificationError(f"{label} produced no summary")
    try:
        return json.loads(payloads[-1])
    except json.JSONDecodeError as exc:
        raise VerificationError(f"invalid {label} output: {exc}") from exc


def collect_marker_json(
    command: Sequence[str],
    *,
    marker: str,
    timeout: float,
    label: str,
    log_path: Path | None = None,
) -> dict[str, Any]:
    result = run_command(command, timeout=timeout, check=False)
    output = (result.stdout or "") + (result.stderr or "")
    if log_path is not None:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        log_path.write_text(output, encoding="utf-8")
    if result.returncode != 0:
        suffix = f"; see {log_path}" if log_path is not None else ""
        raise VerificationError(
            f"{label} failed with code {result.returncode}{suffix}\n"
            f"{output[-5000:]}"
        )
    return parse_marker_json(output, marker=marker, label=label)


def fresh_state_issues(
    s3,
    bootstrap: str,
    *,
    topics: Sequence[str] = EXPECTED_TOPICS,
    buckets: Sequence[str] = ("bronze",),
    checkpoint_layers: Sequence[str] = ("bronze",),
    include_dlq: bool = True,
    topic_ranges_fn: Callable[
        [str, Sequence[str]], dict[str, dict[int, tuple[int, int]]]
    ] = topic_ranges,
) -> list[str]:
    issues: list[str] = []
    existing_buckets = bucket_names(s3)
    for bucket in buckets:
        if bucket not in existing_buckets:
            continue
        prefixes = [f"{topic}/" for topic in topics]
        if include_dlq:
            prefixes.append("_dlq/")
        for prefix in prefixes:
            if prefix_has_objects(s3, bucket, prefix):
                issues.append(f"s3a://{bucket}/{prefix} is not empty")
    if "checkpoints" in existing_buckets:
        for layer in checkpoint_layers:
            if prefix_has_objects(s3, "checkpoints", f"{layer}/"):
                issues.append(f"s3a://checkpoints/{layer} is not empty")

    checked_topics = list(topics)
    if include_dlq:
        checked_topics.append(DLQ_TOPIC)
    ranges = topic_ranges_fn(bootstrap, checked_topics)
    for topic, partitions in ranges.items():
        for partition, (low, high) in sorted(partitions.items()):
            if low != 0 or high != 0:
                issues.append(
                    f"Kafka topic {topic}[{partition}] is not fresh "
                    f"(offsets {low}..{high})"
                )
                break
    return issues


def read_checkpoint_stream_ids(
    s3,
    *,
    layer: str,
    topics: Sequence[str],
    filename: str,
) -> dict[str, str]:
    identifiers: dict[str, str] = {}
    for topic in topics:
        key = f"{layer}/{topic}/{filename}"
        body = s3.get_object(Bucket="checkpoints", Key=key)["Body"].read()
        if len(body) < 2:
            raise VerificationError(f"invalid stream identity file {key}")
        length = int.from_bytes(body[:2], "big")
        if len(body) < 2 + length:
            raise VerificationError(f"truncated stream identity file {key}")
        identifiers[topic] = body[2 : 2 + length].decode("utf-8").strip()
    return identifiers


def wait_for_checkpoint_stream_ids(
    s3,
    *,
    layer: str,
    topics: Sequence[str],
    filename: str,
    process: subprocess.Popen[str],
    timeout: float,
) -> dict[str, str]:
    deadline = time.monotonic() + timeout
    last_error = ""
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise VerificationError(
                f"stream exited before creating checkpoints "
                f"(code {process.returncode})"
            )
        try:
            return read_checkpoint_stream_ids(
                s3, layer=layer, topics=topics, filename=filename
            )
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
