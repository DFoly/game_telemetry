#!/usr/bin/env python3
"""Step 5 end-to-end verification for the Silver layer.

The verifier requires a fresh stack (empty Bronze/Silver/checkpoints/topics)
and then:

1. generates and validates a deterministic noisy dump (duplicates, late
   delivery, clock skew, malformed JSON and schema-changed records);
2. runs the same scenario directly into Kafka;
3. ingests Kafka into Bronze, then Bronze into Silver;
4. publishes two crafted records: one that passes Bronze parsing but fails a
   Silver validation rule, and one valid record older than the persisted
   watermark;
5. drains Bronze and Silver again and reruns Silver once more to prove
   idempotency;
6. reconciles Bronze, Silver, quarantine and the Kafka DLQ against the dump
   and crafted expectations.

Run with ``make verify-silver``.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from botocore.exceptions import ClientError  # noqa: E402

from generators.backfill import (  # noqa: E402
    backfill_summary,
    read_backfill_dump,
    validate_backfill_dump,
)
from generators.config import ScenarioConfig, load_config  # noqa: E402
from generators.contracts import (  # noqa: E402
    SESSION_TOPIC,
    SessionHeartbeatEvent,
    SessionHeartbeatPayload,
    event_key,
    serialize_event,
)
from generators.sinks import KafkaSink  # noqa: E402
from scripts.manage_topics import DLQ_TOPIC, check_topic_contract  # noqa: E402
from scripts.verify_bronze_recovery import (  # noqa: E402
    SPARK_PACKAGES,
    VerificationError,
    _bootstrap_servers,
    _bucket_names,
    _format_failure,
    _load_dotenv,
    _prefix_has_objects,
    _require_services,
    _run,
    _s3_client,
    _stream_env as _bronze_stream_env,
    _tail,
    _topic_ranges,
)
from spark.reconciliation import EXPECTED_TOPICS  # noqa: E402
from spark.silver_reconciliation import (  # noqa: E402
    ExpectedSilverTopic,
    event_ids_checksum,
    expected_silver_from_dump_lines,
)

DEFAULT_SCENARIO = ROOT / "generators" / "scenarios" / "verify_step5.yaml"
DEFAULT_WORK_DIR = ROOT / "data" / "verify" / "step5"
SILVER_RECONCILIATION_MARKER = "SILVER_RECONCILIATION_JSON="
SILVER_STREAM_ID_FILE = "_silver_stream_id"
CRAFTED_VALIDATION_ID = "verify-silver-validation-0001"
CRAFTED_LATE_ID = "verify-silver-late-0001"
CRAFTED_VALIDATION_REASON = "validation:ingest_before_event"
CRAFTED_LATE_REASON = "late:late_event_time"


@dataclass(frozen=True, slots=True)
class CraftedRecord:
    topic: str
    key: str
    value: bytes
    timestamp: datetime
    event_id: str
    expected_reason: str


def _log(message: str) -> None:
    print(message, flush=True)


def _ensure_silver_buckets(s3) -> None:
    for bucket in ("bronze", "silver", "checkpoints"):
        try:
            s3.create_bucket(Bucket=bucket)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code")
            if code not in {"BucketAlreadyOwnedByYou", "BucketAlreadyExists"}:
                raise


def _fresh_state_issues(s3, bootstrap: str) -> list[str]:
    issues: list[str] = []
    buckets = _bucket_names(s3)

    for bucket in ("bronze", "silver"):
        if bucket not in buckets:
            continue
        prefixes = [f"{topic}/" for topic in EXPECTED_TOPICS]
        prefixes.append("_dlq/")
        for prefix in prefixes:
            if _prefix_has_objects(s3, bucket, prefix):
                issues.append(f"s3a://{bucket}/{prefix} is not empty")
    if "checkpoints" in buckets:
        for layer in ("bronze", "silver"):
            if _prefix_has_objects(s3, "checkpoints", f"{layer}/"):
                issues.append(
                    f"s3a://checkpoints/{layer} is not empty"
                )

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


def _require_silver_image() -> None:
    result = _run(
        [
            "docker",
            "exec",
            "spark-master",
            "test",
            "-f",
            "/opt/app/spark/streaming/run_silver.py",
            "-a",
            "-f",
            "/opt/app/spark/verification/run_silver_reconciliation.py",
        ],
        check=False,
    )
    if result.returncode != 0:
        raise VerificationError(
            "the Spark image does not contain the Silver job; rebuild it "
            "with `make up-core`"
        )


def _require_topic_contract(bootstrap: str) -> None:
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": bootstrap})
    issues = check_topic_contract(admin)
    if issues:
        details = "\n".join(f"  - {issue}" for issue in issues)
        raise VerificationError(
            "Kafka topics do not satisfy the declared contract:\n"
            f"{details}\n"
            "Run `make topics` to create or repair the topics, then retry."
        )


def _validate_scenario(config: ScenarioConfig) -> None:
    required = (
        "duplicate_probability",
        "late_flush_probability",
        "malformed_probability",
        "schema_change_probability",
    )
    missing = [
        name
        for name in required
        if getattr(config.delivery, name) <= 0
    ]
    if missing:
        raise VerificationError(
            "Step 5 fixture must enable " + ", ".join(missing)
        )


def crafted_records(config: ScenarioConfig) -> tuple[CraftedRecord, ...]:
    """Build the two deterministic Silver-only failure fixtures."""

    validation_event_time = config.start_time + timedelta(minutes=30)
    validation_ingest_time = validation_event_time - timedelta(seconds=1)
    validation_event = SessionHeartbeatEvent(
        event_id=CRAFTED_VALIDATION_ID,
        event_type="heartbeat",
        event_time=validation_event_time,
        ingest_time=validation_ingest_time,
        schema_version=config.schema_version,
        producer_id=config.producer_id,
        payload=SessionHeartbeatPayload(
            player_id="p_verify_validation",
            session_id="s_verify_validation",
            device_id="d_verify_validation",
            platform="pc",
            client_version="1.0.0",
            ip_region="smoke",
            heartbeat_seq=1,
        ),
    )

    late_event_time = config.start_time - timedelta(hours=3)
    late_ingest_time = late_event_time + timedelta(seconds=1)
    late_event = SessionHeartbeatEvent(
        event_id=CRAFTED_LATE_ID,
        event_type="heartbeat",
        event_time=late_event_time,
        ingest_time=late_ingest_time,
        schema_version=config.schema_version,
        producer_id=config.producer_id,
        payload=SessionHeartbeatPayload(
            player_id="p_verify_late",
            session_id="s_verify_late",
            device_id="d_verify_late",
            platform="pc",
            client_version="1.0.0",
            ip_region="smoke",
            heartbeat_seq=1,
        ),
    )

    return (
        CraftedRecord(
            topic=SESSION_TOPIC,
            key=event_key(SESSION_TOPIC, validation_event),
            value=serialize_event(validation_event),
            timestamp=validation_ingest_time,
            event_id=CRAFTED_VALIDATION_ID,
            expected_reason=CRAFTED_VALIDATION_REASON,
        ),
        CraftedRecord(
            topic=SESSION_TOPIC,
            key=event_key(SESSION_TOPIC, late_event),
            value=serialize_event(late_event),
            timestamp=late_ingest_time,
            event_id=CRAFTED_LATE_ID,
            expected_reason=CRAFTED_LATE_REASON,
        ),
    )


def _publish_crafted(
    bootstrap: str, records: Sequence[CraftedRecord]
) -> None:
    sink = KafkaSink(
        bootstrap, client_id="game-telemetry-verify-silver"
    )
    try:
        for record in records:
            sink.publish_raw(
                topic=record.topic,
                key=record.key,
                value=record.value,
                timestamp=record.timestamp,
            )
    finally:
        sink.close()


def _silver_stream_env(
    *,
    once: bool,
    watermark_delay: str | None = None,
    trigger_interval: str | None = None,
) -> dict[str, str]:
    env = os.environ.copy()
    env["TOPIC"] = ""
    env["ONCE"] = "1" if once else "0"
    env.pop("STARTING_VERSION", None)
    if watermark_delay is None:
        env.pop("WATERMARK_DELAY", None)
    else:
        env["WATERMARK_DELAY"] = watermark_delay
    if trigger_interval is None:
        env.pop("TRIGGER_INTERVAL", None)
    else:
        env["TRIGGER_INTERVAL"] = trigger_interval
    return env


def _run_stream_script(
    script: str,
    log_path: Path,
    *,
    env: Mapping[str, str],
    timeout: float,
) -> None:
    log_path.parent.mkdir(parents=True, exist_ok=True)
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
                f"{script} timed out after {timeout}s; log: {log_path}"
            ) from exc
    if result.returncode != 0:
        raise VerificationError(
            f"{script} failed with code {result.returncode}; "
            f"log: {log_path}\n{_tail(log_path)}"
        )


def _read_stream_ids(
    s3, topics: Sequence[str], *, filename: str
) -> dict[str, str]:
    identifiers: dict[str, str] = {}
    for topic in topics:
        key = f"silver/{topic}/{filename}"
        body = s3.get_object(Bucket="checkpoints", Key=key)[
            "Body"
        ].read()
        if len(body) < 2:
            raise VerificationError(f"invalid stream identity file {key}")
        length = int.from_bytes(body[:2], "big")
        if len(body) < 2 + length:
            raise VerificationError(f"truncated stream identity file {key}")
        identifiers[topic] = body[2 : 2 + length].decode("utf-8").strip()
    return identifiers


def _spark_reconciliation_command() -> list[str]:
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
        "/opt/app/spark/verification/run_silver_reconciliation.py",
    ]


def _collect_spark_results(timeout: float) -> dict[str, Any]:
    result = _run(
        _spark_reconciliation_command(),
        timeout=timeout,
        check=False,
    )
    output = (result.stdout or "") + (result.stderr or "")
    payloads = [
        line.split(SILVER_RECONCILIATION_MARKER, 1)[1]
        for line in output.splitlines()
        if SILVER_RECONCILIATION_MARKER in line
    ]
    if result.returncode != 0 or not payloads:
        raise VerificationError(
            f"Spark Silver reconciliation failed with code "
            f"{result.returncode}\n{output[-5000:]}"
        )
    try:
        return json.loads(payloads[-1])
    except json.JSONDecodeError as exc:
        raise VerificationError(
            f"could not parse Spark Silver reconciliation output: {exc}"
        ) from exc


def _raw_topic_counts(lines: Sequence[object]) -> Counter[str]:
    return Counter(str(getattr(line, "topic")) for line in lines)


def _crafted_expectations(
    records: Sequence[CraftedRecord],
) -> tuple[Counter[str], dict[str, dict[str, int]]]:
    bronze_counts: Counter[str] = Counter()
    quarantine: dict[str, dict[str, int]] = defaultdict(dict)
    for record in records:
        bronze_counts[record.topic] += 1
        reasons = quarantine[record.topic]
        reasons[record.expected_reason] = (
            reasons.get(record.expected_reason, 0) + 1
        )
    return bronze_counts, quarantine


def _compare_results(
    expected: Mapping[str, ExpectedSilverTopic],
    raw_expected: Mapping[str, int],
    crafted: Sequence[CraftedRecord],
    results: Mapping[str, Any],
    *,
    dlq_messages: int,
) -> list[str]:
    errors: list[str] = []
    crafted_bronze, crafted_quarantine = _crafted_expectations(crafted)

    bronze = results.get("bronze", {})
    bronze_dlq = results.get("bronze_dlq", {})
    silver = results.get("silver", {})
    silver_dlq = results.get("silver_dlq", {})

    for topic in EXPECTED_TOPICS:
        want = expected[topic]
        want_bronze = want.normal_records + crafted_bronze.get(topic, 0)
        if int(bronze.get(topic, -1)) != want_bronze:
            errors.append(
                f"bronze {topic}: count {bronze.get(topic)} != "
                f"expected {want_bronze}"
            )
        if int(bronze_dlq.get(topic, -1)) != want.corrupt_records:
            errors.append(
                f"bronze dlq {topic}: count {bronze_dlq.get(topic)} != "
                f"expected {want.corrupt_records}"
            )

        actual_silver = silver.get(topic, {})
        count = int(actual_silver.get("count", -1))
        distinct = int(actual_silver.get("distinct_event_ids", -1))
        if count != want.unique_event_ids:
            errors.append(
                f"silver {topic}: count {count} != expected "
                f"{want.unique_event_ids}"
            )
        if distinct != count:
            errors.append(
                f"silver {topic}: {count - distinct} duplicate event_id "
                f"values ({count} rows, {distinct} distinct)"
            )
        if distinct != want.unique_event_ids:
            errors.append(
                f"silver {topic}: distinct event_ids {distinct} != "
                f"expected {want.unique_event_ids}"
            )
        actual_checksum = str(actual_silver.get("event_ids_checksum", ""))
        if actual_checksum != want.event_ids_checksum:
            errors.append(
                f"silver {topic}: event_ids checksum {actual_checksum} != "
                f"expected {want.event_ids_checksum}"
            )
        if int(actual_silver.get("invalid_dt_rows", -1)) != 0:
            errors.append(
                f"silver {topic}: "
                f"{actual_silver.get('invalid_dt_rows')} rows have wrong dt"
            )
        if int(actual_silver.get("invalid_ingest_rows", -1)) != 0:
            errors.append(
                f"silver {topic}: "
                f"{actual_silver.get('invalid_ingest_rows')} rows have "
                "ingest_time before event_time"
            )
        if list(actual_silver.get("partition_columns", [])) != ["dt"]:
            errors.append(
                f"silver {topic}: partition columns "
                f"{actual_silver.get('partition_columns')} != ['dt']"
            )

        actual_quarantine = silver_dlq.get(topic, {})
        expected_reasons = dict(crafted_quarantine.get(topic, {}))
        expected_count = sum(expected_reasons.values())
        if int(actual_quarantine.get("count", -1)) != expected_count:
            errors.append(
                f"silver dlq {topic}: count {actual_quarantine.get('count')} "
                f"!= expected {expected_count}"
            )
        actual_reasons = dict(actual_quarantine.get("by_reason", {}))
        if actual_reasons != expected_reasons:
            errors.append(
                f"silver dlq {topic}: reasons {actual_reasons} != "
                f"expected {expected_reasons}"
            )

    expected_dlq_messages = sum(
        item.corrupt_records for item in expected.values()
    ) + len(crafted)
    if dlq_messages != expected_dlq_messages:
        errors.append(
            f"Kafka dlq: {dlq_messages} messages != expected "
            f"{expected_dlq_messages}"
        )
    _ = raw_expected
    return errors


def _check_crafted_source_ranges(
    before: Mapping[str, Mapping[int, tuple[int, int]]],
    after: Mapping[str, Mapping[int, tuple[int, int]]],
    crafted: Sequence[CraftedRecord],
) -> None:
    expected_counts = Counter(record.topic for record in crafted)
    errors: list[str] = []
    for topic in EXPECTED_TOPICS:
        before_parts = before.get(topic, {})
        after_parts = after.get(topic, {})
        before_total = sum(
            high - low for low, high in before_parts.values()
        )
        after_total = sum(high - low for low, high in after_parts.values())
        wanted = expected_counts.get(topic, 0)
        if after_total - before_total != wanted:
            errors.append(
                f"{topic}: crafted publish added {after_total - before_total} "
                f"records, expected {wanted}"
            )
        for partition, (low, high) in after_parts.items():
            old = before_parts.get(partition)
            if old is None:
                errors.append(f"{topic}[{partition}]: new partition appeared")
            elif old[0] != low or high < old[1]:
                errors.append(
                    f"{topic}[{partition}]: offsets moved backwards "
                    f"{old} -> {(low, high)}"
                )
    if errors:
        raise _format_failure(
            "crafted publish left Kafka source offsets unexpected", errors
        )


def _check_source_ranges(
    bootstrap: str,
    raw_expected: Mapping[str, int],
) -> dict[str, dict[int, tuple[int, int]]]:
    ranges = _topic_ranges(bootstrap, EXPECTED_TOPICS)
    errors: list[str] = []
    for topic in EXPECTED_TOPICS:
        partitions = ranges.get(topic, {})
        total = sum(high - low for low, high in partitions.values())
        if total != raw_expected.get(topic, 0):
            errors.append(
                f"{topic}: Kafka contains {total} records, "
                f"expected {raw_expected.get(topic, 0)}"
            )
        for partition, (low, _high) in partitions.items():
            if low != 0:
                errors.append(
                    f"{topic}[{partition}]: earliest offset is {low}, "
                    "expected 0"
                )
    if errors:
        raise _format_failure("Kafka source accounting failed", errors)
    return ranges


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

    _log("Step 5: checking local stack and fresh verification state")
    _require_services()
    _require_silver_image()
    _require_topic_contract(bootstrap)
    s3 = _s3_client()
    issues = _fresh_state_issues(s3, bootstrap)
    if issues:
        details = "\n".join(f"  - {issue}" for issue in issues)
        raise VerificationError(
            "verification requires empty Bronze/Silver/checkpoints and "
            f"source topics:\n{details}\n"
            "Reset the local stack with `make nuke && make up-core`, then "
            "run `make topics`."
        )
    _ensure_silver_buckets(s3)
    _log(f"  fresh state confirmed; work directory: {work_dir}")

    config = load_config(scenario)
    _validate_scenario(config)

    _log("Step 5: generating and validating the deterministic noisy dump")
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
            "verify-step5",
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
    if summary.malformed <= 0:
        raise VerificationError("fixture dump contains no malformed records")
    if summary.schema_changed <= 0:
        raise VerificationError("fixture dump contains no schema-changed records")
    if summary.duplicates <= 0:
        raise VerificationError("fixture dump contains no source duplicates")
    validation_errors = validate_backfill_dump(dump, config)
    if validation_errors:
        raise _format_failure("dump validation failed", validation_errors)

    expected = expected_silver_from_dump_lines(dump.lines)
    raw_expected = _raw_topic_counts(dump.lines)
    missing = [
        topic
        for topic in EXPECTED_TOPICS
        if expected[topic].normal_records == 0
    ]
    if missing:
        raise VerificationError(
            f"fixture dump has no normal records for topics: {missing}"
        )
    _log(
        f"  dump: {summary.files} files, {summary.records} records, "
        f"normal={summary.normal}, duplicates={summary.duplicates}, "
        f"malformed={summary.malformed}, "
        f"schema_changed={summary.schema_changed}"
    )

    _log("Step 5: publishing the deterministic noisy scenario to Kafka")
    _run(
        [
            sys.executable,
            "-m",
            "generators",
            "simulate",
            "--config",
            str(scenario),
            "--sink",
            "kafka",
            "--bootstrap-servers",
            bootstrap,
        ],
        env=simulate_env,
    )
    source_ranges = _check_source_ranges(bootstrap, raw_expected)
    _log(
        f"  Kafka source offsets match the dump: "
        f"{sum(raw_expected.values())} records"
    )

    _log("Step 5: ingesting Kafka into Bronze")
    _run_stream_script(
        "scripts/stream_bronze.sh",
        work_dir / "bronze-initial.log",
        env=_bronze_stream_env(once=True),
        timeout=args.ingest_timeout,
    )

    _log("Step 5: processing initial Bronze backlog into Silver")
    _run_stream_script(
        "scripts/stream_silver.sh",
        work_dir / "silver-initial.log",
        env=_silver_stream_env(once=True),
        timeout=args.ingest_timeout,
    )
    silver_ids_before = _read_stream_ids(
        s3, EXPECTED_TOPICS, filename=SILVER_STREAM_ID_FILE
    )

    crafted = crafted_records(config)
    _log(
        "Step 5: publishing crafted validation and late-watermark records"
    )
    _publish_crafted(bootstrap, crafted)
    source_ranges_after_crafted = _topic_ranges(bootstrap, EXPECTED_TOPICS)
    _check_crafted_source_ranges(
        source_ranges, source_ranges_after_crafted, crafted
    )

    _log("Step 5: draining crafted records through Bronze and Silver")
    _run_stream_script(
        "scripts/stream_bronze.sh",
        work_dir / "bronze-crafted.log",
        env=_bronze_stream_env(once=True),
        timeout=args.ingest_timeout,
    )
    _run_stream_script(
        "scripts/stream_silver.sh",
        work_dir / "silver-crafted.log",
        env=_silver_stream_env(once=True),
        timeout=args.ingest_timeout,
    )

    _log("Step 5: rerunning Silver to verify idempotency")
    _run_stream_script(
        "scripts/stream_silver.sh",
        work_dir / "silver-idempotent.log",
        env=_silver_stream_env(once=True),
        timeout=args.ingest_timeout,
    )
    silver_ids_after = _read_stream_ids(
        s3, EXPECTED_TOPICS, filename=SILVER_STREAM_ID_FILE
    )

    _log("Step 5: reconciling Bronze, Silver, quarantine and Kafka DLQ")
    results = _collect_spark_results(timeout=args.reconciliation_timeout)
    final_source_ranges = _topic_ranges(bootstrap, EXPECTED_TOPICS)
    dlq_ranges = _topic_ranges(bootstrap, [DLQ_TOPIC]).get(
        DLQ_TOPIC, {}
    )
    dlq_messages = sum(
        high - low for low, high in dlq_ranges.values()
    )
    errors = _compare_results(
        expected,
        raw_expected,
        crafted,
        results,
        dlq_messages=dlq_messages,
    )
    if final_source_ranges != source_ranges_after_crafted:
        errors.append(
            "source topic offsets changed after crafted publish during "
            "verification"
        )
    if silver_ids_before != silver_ids_after:
        errors.append(
            "Silver checkpoint lineage changed across runs: "
            f"{silver_ids_before} -> {silver_ids_after}"
        )
    if errors:
        raise _format_failure("Silver reconciliation failed", errors)

    for topic in EXPECTED_TOPICS:
        item = expected[topic]
        actual = results["silver"][topic]
        duplicates = item.normal_records - item.unique_event_ids
        _log(
            f"  {topic}: bronze={results['bronze'][topic]} rows, "
            f"silver={actual['count']} unique rows "
            f"({duplicates} source duplicates collapsed), "
            f"bronze_dlq={results['bronze_dlq'][topic]}"
        )
    _log(
        "  Silver quarantine: "
        + ", ".join(
            f"{topic}={results['silver_dlq'][topic]['by_reason']}"
            for topic in EXPECTED_TOPICS
            if results["silver_dlq"][topic]["count"]
        )
    )
    _log(
        f"  Kafka dlq: {dlq_messages} messages "
        f"({sum(item.corrupt_records for item in expected.values())} Bronze "
        f"parse failures + {len(crafted)} Silver failures)"
    )
    _log(
        "  Silver zero duplicate event_id values; rerun added no rows and "
        "checkpoint lineage stayed stable"
    )
    _log(
        f"PASS: Step 5 Silver matched "
        f"{sum(item.unique_event_ids for item in expected.values())} unique "
        "accepted records with quarantine routing"
    )


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Verify the Step 5 Silver pipeline end to end."
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=DEFAULT_SCENARIO,
        help="YAML scenario fixture path.",
    )
    parser.add_argument(
        "--work-dir",
        type=Path,
        default=DEFAULT_WORK_DIR,
        help="Directory for dumps and stream logs.",
    )
    parser.add_argument("--bootstrap-servers")
    parser.add_argument(
        "--ingest-timeout",
        type=float,
        default=420.0,
        help="Timeout in seconds for each Bronze/Silver stream run.",
    )
    parser.add_argument(
        "--reconciliation-timeout",
        type=float,
        default=300.0,
        help="Timeout in seconds for the Spark reconciliation job.",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        run(args)
    except VerificationError as exc:
        print(f"FAIL: {exc}", file=sys.stderr, flush=True)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
