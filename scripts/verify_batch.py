#!/usr/bin/env python3
"""Step 9 end-to-end verification for Airflow batch Gold jobs.

The verifier expects the deterministic Step 5/6/7/8 fixture (Silver,
dimensions, and streaming Gold) to be loaded and the batch Gold tables to be
empty. It runs batch rebuild -> quality gates -> streaming reconciliation ->
Spark verification, reruns the same date to prove idempotency, runs Delta
maintenance and confirms business rows are unchanged, and checks that an
invalid date range is rejected.
"""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.common import load_dotenv  # noqa: E402
from scripts.verification_common import (  # noqa: E402
    VerificationError,
    bucket_names,
    collect_marker_json,
    ensure_buckets,
    format_failure,
    log,
    parse_marker_json,
    prefix_has_objects,
    require_services,
    require_spark_files,
    run_command,
    s3_client,
    spark_job_command,
    tail,
)
from spark.batch.batch_gold_model import (  # noqa: E402
    BATCH_GOLD_TABLES,
    DEFAULT_BRONZE_ROOT,
    DEFAULT_GOLD_ROOT,
    DEFAULT_SILVER_ROOT,
    MATCHMAKING_QUALITY_DAILY_TABLE,
    MONETIZATION_DAILY_TABLE,
    RETENTION_COHORTS_TABLE,
    STREAMING_BATCH_RECONCILIATION_TABLE,
)
from spark.batch.run_batch_gold import BATCH_GOLD_MARKER  # noqa: E402
from spark.batch.run_batch_quality import BATCH_QUALITY_MARKER  # noqa: E402
from spark.batch.run_batch_reconciliation import (  # noqa: E402
    BATCH_RECONCILIATION_MARKER,
)
from spark.batch.run_maintenance import MAINTENANCE_MARKER  # noqa: E402
from spark.verification.reconcile_batch import RESULT_MARKER  # noqa: E402

DEFAULT_FIXTURE_DATE = "2026-01-05"
DEFAULT_WORK_DIR = ROOT / "data" / "verify" / "step9"
SPARK_FILES = (
    "/opt/app/spark/batch/run_batch_gold.py",
    "/opt/app/spark/batch/run_batch_quality.py",
    "/opt/app/spark/batch/run_batch_reconciliation.py",
    "/opt/app/spark/batch/run_maintenance.py",
    "/opt/app/spark/verification/run_batch_verification.py",
)
UPSTREAM_SILVER_PREFIXES = (
    "session_events/",
    "match_events/",
    "purchases/",
    "dim_game_modes/",
)
UPSTREAM_GOLD_PREFIXES = (
    "live_revenue_1m/",
    "live_matchmaking_1m/",
)
KNOWN_FIXTURE_MONETIZATION_TOTALS = {
    "purchase_count": 44,
    "refund_count": 23,
    "gross_revenue_cents": 57_569,
    "refund_amount_cents": 29_928,
    "net_revenue_cents": 27_641,
}

_log = log
_load_dotenv = load_dotenv
_format_failure = format_failure


def _split_s3_root(root: str) -> tuple[str, str]:
    value = root.rstrip("/")
    if not value.startswith("s3a://"):
        raise ValueError(f"invalid S3 root: {root!r}")
    bucket, _, prefix = value.removeprefix("s3a://").partition("/")
    if not bucket:
        raise ValueError(f"invalid S3 root: {root!r}")
    return bucket, f"{prefix}/" if prefix else ""


def batch_fresh_state_issues(
    s3, gold_root: str = DEFAULT_GOLD_ROOT
) -> list[str]:
    issues: list[str] = []
    bucket, prefix = _split_s3_root(gold_root)
    if bucket not in bucket_names(s3):
        return issues
    for table in BATCH_GOLD_TABLES:
        if prefix_has_objects(s3, bucket, f"{prefix}{table}/"):
            issues.append(
                f"s3a://{bucket}/{prefix}{table} is not empty"
            )
    return issues


def upstream_state_issues(
    s3,
    *,
    silver_root: str = DEFAULT_SILVER_ROOT,
    gold_root: str = DEFAULT_GOLD_ROOT,
) -> list[str]:
    issues: list[str] = []
    existing = bucket_names(s3)
    silver_bucket, silver_prefix = _split_s3_root(silver_root)
    gold_bucket, gold_prefix = _split_s3_root(gold_root)
    if silver_bucket not in existing:
        return [
            f"{silver_root} is missing; run `make verify-silver` and "
            "`make verify-dims` first"
        ]
    for prefix in UPSTREAM_SILVER_PREFIXES:
        if not prefix_has_objects(
            s3, silver_bucket, f"{silver_prefix}{prefix}"
        ):
            issues.append(
                f"{silver_root}/{prefix} is empty; run `make verify-silver` "
                "and `make verify-dims` first"
            )
    if gold_bucket not in existing:
        issues.append(
            f"{gold_root} is missing; run `make verify-gold` first"
        )
        return issues
    for prefix in UPSTREAM_GOLD_PREFIXES:
        if not prefix_has_objects(
            s3, gold_bucket, f"{gold_prefix}{prefix}"
        ):
            issues.append(
                f"{gold_root}/{prefix} is empty; run `make verify-gold` "
                "first"
            )
    return issues


def quality_summary_errors(
    summary: Mapping[str, Any], *, scope: str
) -> list[str]:
    errors: list[str] = []
    if summary.get("scope") != scope:
        errors.append(
            f"quality scope {summary.get('scope')!r} != expected {scope!r}"
        )
    if summary.get("passed") is not True:
        errors.append(f"quality gates failed: {summary.get('issues')}")
    issues = summary.get("issues") or []
    if issues:
        errors.append(f"quality summary reported issues: {issues}")
    return errors


def reconciliation_summary_errors(
    summary: Mapping[str, Any],
) -> list[str]:
    errors: list[str] = []
    if int(summary.get("failed", -1)) != 0:
        errors.append(
            f"reconciliation had {summary.get('failed')} failed rows"
        )
    if int(summary.get("rows", 0)) <= 0:
        errors.append("reconciliation wrote no rows")
    return errors


def compare_batch_verification(
    result: Mapping[str, Any],
) -> list[str]:
    errors: list[str] = []
    tables = result.get("tables", {})
    for table in BATCH_GOLD_TABLES:
        report = tables.get(table)
        if not isinstance(report, Mapping):
            errors.append(f"missing verification report for gold.{table}")
            continue
        if not report.get("exists"):
            errors.append(f"gold.{table}: table does not exist")
            continue
        if not report.get("schema_ok"):
            errors.append(f"gold.{table}: schema mismatch")
        if not report.get("expected_columns_ok"):
            errors.append(f"gold.{table}: column order mismatch")
        forbidden = report.get("forbidden_columns") or []
        if forbidden:
            errors.append(
                f"gold.{table}: hidden truth columns present: {forbidden}"
            )
        if int(report.get("rows_outside_range", -1)) != 0:
            errors.append(
                f"gold.{table}: {report.get('rows_outside_range')} rows "
                "outside requested range"
            )
        count = int(report.get("count", -1))
        expected_count = int(report.get("expected_count", -1))
        if count <= 0:
            errors.append(f"gold.{table}: table is empty")
        if count != expected_count:
            errors.append(
                f"gold.{table}: count {count} != expected {expected_count}"
            )
        if int(report.get("duplicate_keys", -1)) != 0:
            errors.append(
                f"gold.{table}: {report.get('duplicate_keys')} duplicate keys"
            )
        if int(report.get("null_keys", -1)) != 0:
            errors.append(f"gold.{table}: null primary keys present")
        if int(report.get("distinct_keys", -1)) != count:
            errors.append(f"gold.{table}: distinct keys != row count")
        if report.get("key_checksum") != report.get(
            "expected_key_checksum"
        ):
            errors.append(
                f"gold.{table}: key checksum {report.get('key_checksum')} "
                f"!= expected {report.get('expected_key_checksum')}"
            )
        if len(str(report.get("row_checksum", ""))) != 64:
            errors.append(f"gold.{table}: invalid row checksum")
        if not report.get("values_match"):
            errors.append(
                f"gold.{table}: values differ from recomputation "
                f"(missing={report.get('missing_keys')}, "
                f"extra={report.get('extra_keys')}, "
                f"mismatches={report.get('value_mismatches')}, "
                f"samples={report.get('sample_mismatches')})"
            )
        if table == STREAMING_BATCH_RECONCILIATION_TABLE:
            failed = int(report.get("failed_reconciliation", -1))
            if failed != 0:
                errors.append(
                    f"gold.{table}: {failed} reconciliation rows failed"
                )
    return errors


def fixture_value_errors(result: Mapping[str, Any]) -> list[str]:
    errors: list[str] = []
    tables = result.get("tables", {})
    monetization = tables.get(MONETIZATION_DAILY_TABLE, {})
    if int(monetization.get("count", -1)) != 1:
        errors.append(
            "fixture: expected one monetization daily row, got "
            f"{monetization.get('count')}"
        )
    totals = monetization.get("totals") or {}
    for key, expected in KNOWN_FIXTURE_MONETIZATION_TOTALS.items():
        actual = totals.get(key)
        if actual != expected:
            errors.append(
                f"fixture: monetization {key} {actual} != expected {expected}"
            )
    retention = tables.get(RETENTION_COHORTS_TABLE, {})
    if int(retention.get("count", 0)) <= 0:
        errors.append("fixture: expected retention cohort rows")
    if int((retention.get("totals") or {}).get("cohort_players", 0)) <= 0:
        errors.append("fixture: expected non-zero cohort_players")
    matchmaking = tables.get(MATCHMAKING_QUALITY_DAILY_TABLE, {})
    if int(matchmaking.get("count", -1)) != 1:
        errors.append(
            "fixture: expected one matchmaking daily row, got "
            f"{matchmaking.get('count')}"
        )
    matchmaking_totals = matchmaking.get("totals") or {}
    if int(matchmaking_totals.get("queue_time_samples", 0)) <= 0:
        errors.append("fixture: expected matchmaking queue time samples")
    reconciliation = tables.get(STREAMING_BATCH_RECONCILIATION_TABLE, {})
    if int(reconciliation.get("count", 0)) <= 0:
        errors.append("fixture: expected reconciliation rows")
    return errors


def compare_batch_state(
    first: Mapping[str, Any], second: Mapping[str, Any]
) -> list[str]:
    errors: list[str] = []
    first_tables = first.get("tables", {})
    second_tables = second.get("tables", {})
    for table in BATCH_GOLD_TABLES:
        before = first_tables.get(table, {})
        after = second_tables.get(table, {})
        for field in ("count", "key_checksum", "row_checksum"):
            if before.get(field) != after.get(field):
                errors.append(
                    f"gold.{table}: rerun changed {field} "
                    f"{before.get(field)} -> {after.get(field)}"
                )
    return errors


def maintenance_errors(summary: Mapping[str, Any]) -> list[str]:
    errors: list[str] = []
    if int(summary.get("optimized", 0)) <= 0:
        errors.append("maintenance optimized no tables")
    if int(summary.get("vacuum_retain_hours", 0)) < 168:
        errors.append(
            "maintenance vacuum retention below 168 hours: "
            f"{summary.get('vacuum_retain_hours')}"
        )
    return errors


def _require_services_and_image() -> None:
    require_services()
    require_spark_files(
        SPARK_FILES,
        message=(
            "the Spark image does not contain the Step 9 batch jobs; "
            "rebuild it with `make up-core`"
        ),
        runner=run_command,
    )


def _run_script(
    script: str,
    *,
    values: Mapping[str, str],
    marker: str,
    log_path: Path,
    timeout: float,
    label: str,
) -> dict[str, Any]:
    env = os.environ.copy()
    env.update(values)
    result = run_command(
        ["bash", script],
        env=env,
        timeout=timeout,
        check=False,
    )
    output = (result.stdout or "") + (result.stderr or "")
    log_path.write_text(output, encoding="utf-8")
    if result.returncode != 0:
        raise VerificationError(
            f"{label} failed with code {result.returncode}; "
            f"log: {log_path}\n{tail(log_path)}"
        )
    return parse_marker_json(output, marker=marker, label=label)


def _run_batch_gold(
    date: str,
    *,
    work_dir: Path,
    timeout: float,
    log_name: str,
    gold_root: str,
    silver_root: str,
) -> dict[str, Any]:
    return _run_script(
        "scripts/batch_gold.sh",
        values={
            "START_DATE": date,
            "END_DATE": date,
            "GOLD_ROOT": gold_root,
            "SILVER_ROOT": silver_root,
        },
        marker=BATCH_GOLD_MARKER,
        log_path=work_dir / log_name,
        timeout=timeout,
        label="batch Gold rebuild",
    )


def _run_quality(
    date: str,
    *,
    scope: str,
    work_dir: Path,
    timeout: float,
    log_name: str,
    gold_root: str,
    silver_root: str,
) -> dict[str, Any]:
    return _run_script(
        "scripts/batch_quality.sh",
        values={
            "START_DATE": date,
            "END_DATE": date,
            "SCOPE": scope,
            "GOLD_ROOT": gold_root,
            "SILVER_ROOT": silver_root,
        },
        marker=BATCH_QUALITY_MARKER,
        log_path=work_dir / log_name,
        timeout=timeout,
        label=f"batch quality gates ({scope})",
    )


def _run_reconciliation(
    date: str,
    *,
    work_dir: Path,
    timeout: float,
    log_name: str,
    gold_root: str,
) -> dict[str, Any]:
    return _run_script(
        "scripts/batch_reconciliation.sh",
        values={
            "START_DATE": date,
            "END_DATE": date,
            "GOLD_ROOT": gold_root,
        },
        marker=BATCH_RECONCILIATION_MARKER,
        log_path=work_dir / log_name,
        timeout=timeout,
        label="batch reconciliation",
    )


def _run_maintenance(
    *,
    work_dir: Path,
    timeout: float,
    log_name: str,
    bronze_root: str,
    gold_root: str,
    silver_root: str,
) -> dict[str, Any]:
    return _run_script(
        "scripts/maintenance.sh",
        values={
            "BRONZE_ROOT": bronze_root,
            "GOLD_ROOT": gold_root,
            "SILVER_ROOT": silver_root,
        },
        marker=MAINTENANCE_MARKER,
        log_path=work_dir / log_name,
        timeout=timeout,
        label="Delta maintenance",
    )


def _verify_tables(
    date: str,
    *,
    work_dir: Path,
    timeout: float,
    log_name: str,
    gold_root: str,
    silver_root: str,
) -> dict[str, Any]:
    return collect_marker_json(
        spark_job_command(
            "/opt/app/spark/verification/run_batch_verification.py",
            "--start-date",
            date,
            "--end-date",
            date,
            "--gold-root",
            gold_root,
            "--silver-root",
            silver_root,
        ),
        marker=RESULT_MARKER,
        timeout=timeout,
        label="Spark batch verification",
        log_path=work_dir / log_name,
    )


def run(args: argparse.Namespace) -> None:
    _load_dotenv()
    work_dir = Path(args.work_dir).resolve()
    if work_dir in {ROOT, ROOT.parent, Path("/")}:
        raise VerificationError(f"unsafe work directory: {work_dir}")
    work_dir.mkdir(parents=True, exist_ok=True)
    date = args.date
    gold_root = args.gold_root
    silver_root = args.silver_root
    bronze_root = args.bronze_root

    _log("Step 9: checking local stack, upstream fixtures and clean batch state")
    _require_services_and_image()
    s3 = s3_client()
    issues = batch_fresh_state_issues(
        s3, gold_root=gold_root
    ) + upstream_state_issues(
        s3, silver_root=silver_root, gold_root=gold_root
    )
    if issues:
        details = "\n".join(f"  - {issue}" for issue in issues)
        raise VerificationError(
            "Batch verification requires the completed Step 5/6/7/8 fixture "
            f"and clean batch Gold tables:\n{details}\n"
            "Reset with `make nuke && make up-core && make up-airflow && "
            "make topics`, run `make verify-silver`, `make verify-dims`, "
            "`make verify-gold`, then retry."
        )
    _log("  clean batch state confirmed; Silver and streaming Gold present")
    gold_bucket, _ = _split_s3_root(gold_root)
    ensure_buckets(s3, (gold_bucket,))

    _log("Step 9: rebuilding batch Gold tables and running quality gates")
    gold_summary = _run_batch_gold(
        date,
        work_dir=work_dir,
        timeout=args.batch_timeout,
        log_name="batch-gold-1.log",
        gold_root=gold_root,
        silver_root=silver_root,
    )
    counts = gold_summary.get("counts", {})
    if not counts or any(int(count) <= 0 for count in counts.values()):
        raise VerificationError(
            f"batch Gold rebuild produced empty tables: {gold_summary}"
        )
    quality_summary = _run_quality(
        date,
        scope="batch",
        work_dir=work_dir,
        timeout=args.quality_timeout,
        log_name="batch-quality-batch-1.log",
        gold_root=gold_root,
        silver_root=silver_root,
    )
    errors = quality_summary_errors(quality_summary, scope="batch")
    if errors:
        raise _format_failure("batch quality gates failed", errors)

    _log("Step 9: reconciling batch results with streaming Gold")
    reconciliation_summary = _run_reconciliation(
        date,
        work_dir=work_dir,
        timeout=args.reconciliation_timeout,
        log_name="batch-reconcile-1.log",
        gold_root=gold_root,
    )
    errors = reconciliation_summary_errors(reconciliation_summary)
    if errors:
        raise _format_failure(
            "streaming-vs-batch reconciliation failed", errors
        )
    quality_summary = _run_quality(
        date,
        scope="all",
        work_dir=work_dir,
        timeout=args.quality_timeout,
        log_name="batch-quality-all-1.log",
        gold_root=gold_root,
        silver_root=silver_root,
    )
    errors = quality_summary_errors(quality_summary, scope="all")
    if errors:
        raise _format_failure(
            "quality gates failed after reconciliation", errors
        )

    _log("Step 9: verifying batch tables against Silver recomputation")
    first = _verify_tables(
        date,
        work_dir=work_dir,
        timeout=args.verification_timeout,
        log_name="verify-batch-1.log",
        gold_root=gold_root,
        silver_root=silver_root,
    )
    errors = compare_batch_verification(first)
    errors.extend(fixture_value_errors(first))
    if errors:
        raise _format_failure("first batch verification failed", errors)

    _log("Step 9: rerunning the same date to verify backfill idempotency")
    _run_batch_gold(
        date,
        work_dir=work_dir,
        timeout=args.batch_timeout,
        log_name="batch-gold-2.log",
        gold_root=gold_root,
        silver_root=silver_root,
    )
    second = _verify_tables(
        date,
        work_dir=work_dir,
        timeout=args.verification_timeout,
        log_name="verify-batch-2.log",
        gold_root=gold_root,
        silver_root=silver_root,
    )
    errors = compare_batch_verification(second)
    errors.extend(compare_batch_state(first, second))
    if errors:
        raise _format_failure("batch idempotency verification failed", errors)

    _log("Step 9: running Delta maintenance and confirming unchanged rows")
    maintenance_summary = _run_maintenance(
        work_dir=work_dir,
        timeout=args.maintenance_timeout,
        log_name="maintenance.log",
        bronze_root=bronze_root,
        gold_root=gold_root,
        silver_root=silver_root,
    )
    errors = maintenance_errors(maintenance_summary)
    if errors:
        raise _format_failure("maintenance verification failed", errors)

    third = _verify_tables(
        date,
        work_dir=work_dir,
        timeout=args.verification_timeout,
        log_name="verify-batch-3.log",
        gold_root=gold_root,
        silver_root=silver_root,
    )
    errors = compare_batch_verification(third)
    errors.extend(compare_batch_state(second, third))
    if errors:
        raise _format_failure("maintenance changed batch business rows", errors)

    _log("Step 9: checking invalid backfill dates are rejected")
    env = os.environ.copy()
    env.update(
        {
            "START_DATE": "2026-01-06",
            "END_DATE": "2026-01-05",
            "GOLD_ROOT": gold_root,
            "SILVER_ROOT": silver_root,
        }
    )
    invalid_result = run_command(
        ["bash", "scripts/batch_gold.sh"],
        env=env,
        timeout=args.batch_timeout,
        check=False,
    )
    invalid_output = (invalid_result.stdout or "") + (
        invalid_result.stderr or ""
    )
    (work_dir / "invalid-range.log").write_text(
        invalid_output, encoding="utf-8"
    )
    if invalid_result.returncode == 0:
        raise VerificationError(
            "invalid date range was accepted by batch Gold rebuild"
        )
    if "is after" not in invalid_output and "FAIL" not in invalid_output:
        raise VerificationError(
            "invalid date range failed without a clear error; see "
            f"{work_dir / 'invalid-range.log'}"
        )

    tables = second["tables"]
    for table in BATCH_GOLD_TABLES:
        report = tables[table]
        _log(
            f"  {table}: {report['count']} rows, "
            f"checksum={str(report['key_checksum'])[:12]}..."
        )
    _log(
        f"  maintenance: optimized={maintenance_summary['optimized']} tables, "
        f"skipped={len(maintenance_summary['skipped'])}"
    )
    _log(
        "PASS: Step 9 batch Gold verified (Schema/Silver recomputation, "
        "quality gates, streaming reconciliation, idempotent backfill, "
        "maintenance, invalid range rejection)"
    )


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Verify the Step 9 Airflow batch Gold pipeline end to end."
    )
    parser.add_argument(
        "--date",
        default=DEFAULT_FIXTURE_DATE,
        help="Fixture UTC date to rebuild and verify.",
    )
    parser.add_argument(
        "--silver-root",
        default=DEFAULT_SILVER_ROOT,
        help="Silver root containing the fixture event tables and dimensions.",
    )
    parser.add_argument(
        "--gold-root",
        default=DEFAULT_GOLD_ROOT,
        help="Gold root for batch outputs and streaming reconciliation inputs.",
    )
    parser.add_argument(
        "--bronze-root",
        default=DEFAULT_BRONZE_ROOT,
        help="Bronze root passed to maintenance.",
    )
    parser.add_argument(
        "--work-dir",
        type=Path,
        default=DEFAULT_WORK_DIR,
        help="Directory for batch job logs.",
    )
    parser.add_argument("--batch-timeout", type=float, default=600.0)
    parser.add_argument("--quality-timeout", type=float, default=600.0)
    parser.add_argument("--reconciliation-timeout", type=float, default=600.0)
    parser.add_argument("--verification-timeout", type=float, default=600.0)
    parser.add_argument("--maintenance-timeout", type=float, default=1800.0)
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
