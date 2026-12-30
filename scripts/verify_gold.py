#!/usr/bin/env python3
"""Step 7 end-to-end verification for Gold Delta tables and Postgres serving.

The verifier expects the Step 5 Silver fixture and Step 6 dimensions to be
already loaded (``make verify-silver`` then ``make verify-dims``). It checks
that Gold Delta tables, checkpoints and serving rows are in a clean starting
state, runs all five Gold streams once, reconciles Delta against batch
aggregates recomputed from Silver, compares Postgres serving tables against
Delta, then reruns the stream to prove idempotency.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.common import (  # noqa: E402
    load_dotenv,
    postgres_connection_settings,
)
from scripts.verification_common import (  # noqa: E402
    VerificationError,
    bucket_names,
    collect_marker_json,
    ensure_buckets,
    format_failure,
    log,
    prefix_has_objects,
    read_checkpoint_stream_ids,
    require_services,
    require_spark_files,
    run_command,
    run_logged_script,
    s3_client,
    spark_job_command,
    stream_env,
)
from spark.gold_reconciliation import (  # noqa: E402
    compare_table_rows,
    gold_key_checksum,
    gold_row_checksum,
    wire_row,
)
from spark.streaming.gold_model import (  # noqa: E402
    ANTI_CHEAT_TABLE,
    GOLD_COLUMNS,
    GOLD_PRIMARY_KEYS,
    GOLD_STREAM_ID_FILE,
    GOLD_TABLES,
    SERVING_PRIMARY_KEYS,
)

DEFAULT_WORK_DIR = ROOT / "data" / "verify" / "step7"
GOLD_RECONCILIATION_MARKER = "GOLD_RECONCILIATION_JSON="
SPARK_FILES = (
    "/opt/app/spark/streaming/run_gold.py",
    "/opt/app/spark/verification/run_gold_reconciliation.py",
    "/opt/app/scripts/postgres_serving_schema.sql",
)
UPSTREAM_PREFIXES = (
    "session_events/",
    "match_events/",
    "gameplay_events/",
    "server_metrics/",
    "purchases/",
    "reports/",
    "dim_players/",
    "dim_servers/",
    "dim_game_modes/",
)
STREAM_ENV_OVERRIDES = (
    "TARGET",
    "WATERMARK_DELAY",
    "TRIGGER_INTERVAL",
    "STARTING_VERSION",
    "WINDOW_DURATION",
    "FEATURE_WINDOW",
    "SNAPSHOT_INTERVAL_SECONDS",
    "MIN_DAMAGE_EVENTS",
    "AIM_ACCURACY_THRESHOLD",
    "AIM_HEADSHOT_RATE_THRESHOLD",
    "REACTION_TIME_THRESHOLD_MS",
    "INFO_PRE_AIM_RATIO_THRESHOLD",
    "MIN_REPORTS",
)

_log = log
_load_dotenv = load_dotenv
_format_failure = format_failure


def _connect_postgres():
    import psycopg

    return psycopg.connect(**postgres_connection_settings())


def _table_columns(cur, table: str) -> list[str]:
    cur.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = 'serving' AND table_name = %s "
        "ORDER BY ordinal_position",
        (table,),
    )
    return [str(row[0]) for row in cur.fetchall()]


def fetch_postgres_serving() -> dict[str, dict[str, Any]]:
    """Read columns and rows for every serving table if it exists."""

    state: dict[str, dict[str, Any]] = {}
    with _connect_postgres() as conn:
        with conn.cursor() as cur:
            for table in GOLD_TABLES:
                columns = _table_columns(cur, table)
                if not columns:
                    state[table] = {"columns": [], "rows": []}
                    continue
                order_by = ", ".join(SERVING_PRIMARY_KEYS[table])
                cur.execute(
                    f"SELECT {', '.join(columns)} "
                    f"FROM serving.{table} ORDER BY {order_by}"
                )
                rows = [
                    dict(zip(columns, row, strict=True))
                    for row in cur.fetchall()
                ]
                state[table] = {"columns": columns, "rows": rows}
    return state


def gold_fresh_state_issues(s3) -> list[str]:
    issues: list[str] = []
    existing = bucket_names(s3)
    if "gold" in existing:
        for table in GOLD_TABLES:
            if prefix_has_objects(s3, "gold", f"{table}/"):
                issues.append(f"s3a://gold/{table} is not empty")
    if "checkpoints" in existing and prefix_has_objects(
        s3, "checkpoints", "gold/"
    ):
        issues.append("s3a://checkpoints/gold is not empty")
    return issues


def upstream_state_issues(s3) -> list[str]:
    issues: list[str] = []
    existing = bucket_names(s3)
    if "silver" not in existing:
        return ["s3a://silver is missing; run make verify-silver and make verify-dims"]
    for prefix in UPSTREAM_PREFIXES:
        if not prefix_has_objects(s3, "silver", prefix):
            issues.append(
                f"s3a://silver/{prefix} is empty; run make verify-silver "
                "and make verify-dims first"
            )
    return issues


def serving_empty_issues(
    state: Mapping[str, Mapping[str, Any]],
) -> list[str]:
    issues: list[str] = []
    for table in GOLD_TABLES:
        rows = state.get(table, {}).get("rows", [])
        if rows:
            issues.append(
                f"serving.{table} has {len(rows)} rows; reset serving tables"
            )
    return issues


def compare_gold_reconciliation(
    result: Mapping[str, Any],
) -> list[str]:
    errors: list[str] = []
    tables = result.get("tables", {})
    for table in GOLD_TABLES:
        report = tables.get(table)
        if not isinstance(report, Mapping):
            errors.append(f"missing reconciliation report for gold.{table}")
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
        count = int(report.get("count", -1))
        expected_count = int(report.get("expected_count", -1))
        if count <= 0:
            errors.append(f"gold.{table}: table is empty")
        if count != expected_count:
            errors.append(
                f"gold.{table}: count {count} != expected {expected_count}"
            )
        if int(report.get("distinct_keys", -1)) != count:
            errors.append(f"gold.{table}: duplicate primary keys")
        if int(report.get("duplicate_keys", -1)) != 0:
            errors.append(
                f"gold.{table}: {report.get('duplicate_keys')} duplicate keys"
            )
        if int(report.get("null_keys", -1)) != 0:
            errors.append(f"gold.{table}: null primary keys present")
        if int(report.get("updated_at_null", -1)) != 0:
            errors.append(f"gold.{table}: null updated_at values present")
        key_checksum = str(report.get("key_checksum", ""))
        expected_key_checksum = str(
            report.get("expected_key_checksum", "")
        )
        if key_checksum != expected_key_checksum:
            errors.append(
                f"gold.{table}: key checksum {key_checksum} != "
                f"expected {expected_key_checksum}"
            )
        if len(str(report.get("row_checksum", ""))) != 64:
            errors.append(f"gold.{table}: invalid row checksum")
        if not report.get("values_match"):
            errors.append(
                f"gold.{table}: values differ from batch expectations "
                f"(missing={report.get('missing_keys')}, "
                f"extra={report.get('extra_keys')}, "
                f"mismatches={report.get('value_mismatches')}, "
                f"samples={report.get('sample_mismatches')})"
            )
        if table == ANTI_CHEAT_TABLE:
            flagged = int(report.get("flagged_count", 0))
            if flagged <= 0:
                errors.append(
                    "gold.anti_cheat_flags: fixture produced no flagged players"
                )
    return errors


def compare_postgres_serving(
    state: Mapping[str, Mapping[str, Any]],
    reconciliation: Mapping[str, Any],
) -> list[str]:
    errors: list[str] = []
    tables = reconciliation.get("tables", {})
    for table in GOLD_TABLES:
        report = tables.get(table)
        if not isinstance(report, Mapping):
            errors.append(f"postgres serving.{table}: missing Delta report")
            continue
        entry = state.get(table, {})
        columns = tuple(entry.get("columns", ()))
        rows = list(entry.get("rows", []))
        if columns != GOLD_COLUMNS[table]:
            errors.append(
                f"serving.{table}: columns {columns} != "
                f"expected {GOLD_COLUMNS[table]}"
            )
            continue
        if table == ANTI_CHEAT_TABLE:
            latest_rows = list(report.get("latest_rows", []))
            if len(rows) != len(latest_rows):
                errors.append(
                    f"serving.{table}: count {len(rows)} != latest Delta "
                    f"rows {len(latest_rows)}"
                )
            pg_wire = [wire_row(row) for row in rows]
            comparison = compare_table_rows(
                table, latest_rows, pg_wire
            )
            if (
                comparison.missing_keys
                or comparison.extra_keys
                or comparison.value_mismatches
            ):
                errors.append(
                    f"serving.{table}: latest-per-player mismatch "
                    f"(missing={comparison.missing_keys}, "
                    f"extra={comparison.extra_keys}, "
                    f"mismatches={comparison.value_mismatches})"
                )
            continue
        expected_count = int(report.get("count", -1))
        if len(rows) != expected_count:
            errors.append(
                f"serving.{table}: count {len(rows)} != Delta {expected_count}"
            )
        if len(rows) != len(set(
            tuple(str(row[key]) for key in GOLD_PRIMARY_KEYS[table])
            for row in rows
        )):
            errors.append(f"serving.{table}: duplicate primary keys")
        pg_checksum = gold_key_checksum(table, rows)
        if pg_checksum != str(report.get("key_checksum", "")):
            errors.append(
                f"serving.{table}: key checksum {pg_checksum} != "
                f"Delta {report.get('key_checksum')}"
            )
    return errors


def serving_state_fingerprint(
    state: Mapping[str, Mapping[str, Any]],
) -> dict[str, str]:
    return {
        table: gold_row_checksum(table, state[table]["rows"])
        for table in GOLD_TABLES
    }


def compare_rerun_state(
    first: Mapping[str, Any],
    second: Mapping[str, Any],
) -> list[str]:
    errors: list[str] = []
    first_tables = first.get("tables", {})
    second_tables = second.get("tables", {})
    for table in GOLD_TABLES:
        before = first_tables.get(table, {})
        after = second_tables.get(table, {})
        for field in ("count", "key_checksum", "row_checksum"):
            if before.get(field) != after.get(field):
                errors.append(
                    f"gold.{table}: rerun changed {field} "
                    f"{before.get(field)} -> {after.get(field)}"
                )
    return errors


def compare_serving_rerun(
    first: Mapping[str, str], second: Mapping[str, str]
) -> list[str]:
    return [
        f"serving.{table}: rerun changed rows"
        for table in GOLD_TABLES
        if first.get(table) != second.get(table)
    ]


def _require_services_and_image() -> None:
    require_services(
        containers=(
            "kafka",
            "minio",
            "postgres",
            "spark-master",
            "spark-worker",
        )
    )
    require_spark_files(
        SPARK_FILES,
        message=(
            "the Spark image does not contain the Step 7 Gold job or serving "
            "DDL; rebuild it with `make up-core`"
        ),
        runner=run_command,
    )
    result = run_command(
        [
            "docker",
            "exec",
            "spark-master",
            "/opt/venv/bin/python",
            "-c",
            "import psycopg",
        ],
        check=False,
    )
    if result.returncode != 0:
        raise VerificationError(
            "the Spark image lacks psycopg; rebuild it with `make up-core`"
        )


def _stream_gold(log_path: Path, *, timeout: float) -> None:
    env = stream_env(
        once=True,
        values={name: None for name in STREAM_ENV_OVERRIDES},
    )
    run_logged_script(
        "scripts/stream_gold.sh",
        log_path,
        env=env,
        timeout=timeout,
        label="Gold streaming run",
    )


def _reconcile(
    log_path: Path, *, timeout: float
) -> dict[str, Any]:
    return collect_marker_json(
        spark_job_command(
            "/opt/app/spark/verification/run_gold_reconciliation.py"
        ),
        marker=GOLD_RECONCILIATION_MARKER,
        timeout=timeout,
        label="Spark Gold reconciliation",
        log_path=log_path,
    )


def _stream_ids(s3) -> dict[str, str]:
    return read_checkpoint_stream_ids(
        s3,
        layer="gold",
        topics=GOLD_TABLES,
        filename=GOLD_STREAM_ID_FILE,
    )


def _print_summary(result: Mapping[str, Any]) -> None:
    tables = result["tables"]
    for table in GOLD_TABLES:
        report = tables[table]
        suffix = ""
        if table == ANTI_CHEAT_TABLE:
            suffix = f", flagged={report.get('flagged_count')}"
        _log(
            f"  {table}: {report['count']} rows, "
            f"checksum={str(report['key_checksum'])[:12]}...{suffix}"
        )


def run(args: argparse.Namespace) -> None:
    _load_dotenv()
    work_dir = Path(args.work_dir).resolve()
    if work_dir == ROOT or work_dir == ROOT.parent or work_dir == Path("/"):
        raise VerificationError(f"unsafe work directory: {work_dir}")
    work_dir.mkdir(parents=True, exist_ok=True)

    _log("Step 7: checking local stack, upstream fixtures and clean Gold state")
    _require_services_and_image()
    s3 = s3_client()
    issues = gold_fresh_state_issues(s3) + upstream_state_issues(s3)
    initial_state = fetch_postgres_serving()
    issues.extend(serving_empty_issues(initial_state))
    if issues:
        details = "\n".join(f"  - {issue}" for issue in issues)
        raise VerificationError(
            "Gold verification requires the completed Step 5/6 fixture and a "
            f"clean Gold starting state:\n{details}\n"
            "Reset with `make nuke && make up-core && make topics`, then run "
            "`make verify-silver`, `make verify-dims`, and retry."
        )
    _log("  clean Gold state confirmed; Silver and dimension fixtures present")
    ensure_buckets(s3, ("gold",))

    _log("Step 7: streaming Silver into Gold and Postgres serving")
    _stream_gold(work_dir / "gold-stream-1.log", timeout=args.ingest_timeout)
    stream_ids_first = _stream_ids(s3)

    _log("Step 7: reconciling Gold Delta against batch aggregates from Silver")
    recon_first = _reconcile(
        work_dir / "reconcile-gold-1.log",
        timeout=args.reconciliation_timeout,
    )
    errors = compare_gold_reconciliation(recon_first)
    if errors:
        raise _format_failure("first Gold reconciliation failed", errors)

    _log("Step 7: comparing Postgres serving tables against Delta")
    serving_first = fetch_postgres_serving()
    errors = compare_postgres_serving(serving_first, recon_first)
    if errors:
        raise _format_failure("Postgres serving comparison failed", errors)
    fingerprint_first = serving_state_fingerprint(serving_first)
    _print_summary(recon_first)

    _log("Step 7: rerunning Gold stream to verify idempotency")
    _stream_gold(work_dir / "gold-stream-2.log", timeout=args.ingest_timeout)
    stream_ids_second = _stream_ids(s3)
    recon_second = _reconcile(
        work_dir / "reconcile-gold-2.log",
        timeout=args.reconciliation_timeout,
    )
    errors = compare_gold_reconciliation(recon_second)
    errors.extend(compare_rerun_state(recon_first, recon_second))
    if stream_ids_first != stream_ids_second:
        errors.append(
            "Gold checkpoint lineages changed across runs: "
            f"{stream_ids_first} -> {stream_ids_second}"
        )
    serving_second = fetch_postgres_serving()
    errors.extend(compare_postgres_serving(serving_second, recon_second))
    errors.extend(
        compare_serving_rerun(
            fingerprint_first,
            serving_state_fingerprint(serving_second),
        )
    )
    if errors:
        raise _format_failure("Gold idempotency verification failed", errors)

    total = sum(
        int(recon_second["tables"][table]["count"])
        for table in GOLD_TABLES
    )
    _log(
        "  rerun added no rows and changed no values; checkpoints and stream "
        "identities stayed stable"
    )
    _log(
        f"PASS: Step 7/8 Gold verified {total} rows across Delta and Postgres "
        "serving (5 live tables, latest anti-cheat flags per player)"
    )


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Verify the Step 7 Gold streaming pipeline end to end."
    )
    parser.add_argument(
        "--work-dir",
        type=Path,
        default=DEFAULT_WORK_DIR,
        help="Directory for stream and reconciliation logs.",
    )
    parser.add_argument(
        "--ingest-timeout",
        type=float,
        default=900.0,
        help="Timeout in seconds for each stream-gold run.",
    )
    parser.add_argument(
        "--reconciliation-timeout",
        type=float,
        default=300.0,
        help="Timeout in seconds for each Spark reconciliation job.",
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
