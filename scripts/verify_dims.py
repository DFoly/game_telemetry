#!/usr/bin/env python3
"""Step 6 end-to-end verification for Postgres and Delta dimensions.

The verifier loads the deterministic dimension fixture into Postgres, snapshots
it into Bronze/Silver Delta through Spark JDBC, checks row counts, key sets,
column types and Silver enrichment joins, then reruns the load and sync to
prove idempotency (raw Bronze may keep one append-only snapshot per run).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from generators.config import ScenarioConfig, load_config  # noqa: E402
from scripts.load_dims_postgres import (  # noqa: E402
    COLUMNS,
    PRIMARY_KEYS,
    DimensionRows,
    connection_settings,
    dimension_rows,
)
from scripts.verify_bronze_recovery import (  # noqa: E402
    SPARK_PACKAGES,
    VerificationError,
    _format_failure,
    _load_dotenv,
    _run,
)
from spark.dimensions_model import (  # noqa: E402
    composite_key_checksum,
    keys_checksum,
)

DEFAULT_SCENARIO = ROOT / "generators" / "scenarios" / "verify_step5.yaml"
DEFAULT_WORK_DIR = ROOT / "data" / "verify" / "step6"
DIM_SYNC_MARKER = "DIM_SYNC_JSON="
DIM_RECONCILIATION_MARKER = "DIM_RECONCILIATION_JSON="
TABLE_ORDER = ("players", "devices", "game_modes", "servers")


def _log(message: str) -> None:
    print(message, flush=True)


def _key_checksum_from_rows(
    table: str, rows: Sequence[Sequence[Any]]
) -> str:
    columns = COLUMNS[table]
    indexes = [columns.index(key) for key in PRIMARY_KEYS[table]]
    keys = [tuple(str(row[index]) for index in indexes) for row in rows]
    if len(PRIMARY_KEYS[table]) == 1:
        return keys_checksum(key[0] for key in keys)
    return composite_key_checksum(tuple(key) for key in keys)


def expected_dimension_state(
    config: ScenarioConfig,
) -> tuple[dict[str, int], dict[str, str], DimensionRows]:
    rows = dimension_rows(config)
    mapping = rows.as_mapping()
    counts = rows.counts()
    checksums = {
        table: _key_checksum_from_rows(table, mapping[table])
        for table in TABLE_ORDER
    }
    return counts, checksums, rows


def _connect_postgres():
    import psycopg

    return psycopg.connect(**connection_settings())


def postgres_dimension_state(
    expected: DimensionRows,
) -> tuple[dict[str, int], dict[str, str]]:
    """Check Postgres columns/rows exactly mirror the generated dimensions."""

    expected_mapping = expected.as_mapping()
    counts: dict[str, int] = {}
    checksums: dict[str, str] = {}
    with _connect_postgres() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT table_name, column_name "
                "FROM information_schema.columns "
                "WHERE table_schema = 'dims' "
                "ORDER BY table_name, ordinal_position"
            )
            columns: dict[str, list[str]] = {}
            for table_name, column_name in cur.fetchall():
                columns.setdefault(table_name, []).append(column_name)
            unexpected_tables = set(columns) - set(TABLE_ORDER)
            if unexpected_tables:
                raise VerificationError(
                    f"unexpected tables in dims schema: {sorted(unexpected_tables)}"
                )
            for table in TABLE_ORDER:
                actual_columns = tuple(columns.get(table, ()))
                if actual_columns != COLUMNS[table]:
                    raise VerificationError(
                        f"dims.{table} columns {actual_columns} != "
                        f"expected {COLUMNS[table]}"
                    )
            for table in TABLE_ORDER:
                key_columns = ", ".join(PRIMARY_KEYS[table])
                cur.execute(
                    f"SELECT count(*) FROM dims.{table}"
                )
                counts[table] = int(cur.fetchone()[0])
                column_list = ", ".join(COLUMNS[table])
                cur.execute(
                    f"SELECT {column_list} FROM dims.{table} "
                    f"ORDER BY {key_columns}"
                )
                actual_rows = [tuple(row) for row in cur.fetchall()]
                expected_rows = [tuple(row) for row in expected_mapping[table]]
                if actual_rows != expected_rows:
                    raise VerificationError(
                        f"dims.{table} rows do not match the generated scenario"
                    )
                checksums[table] = _key_checksum_from_rows(table, actual_rows)
    return counts, checksums


def _inject_postgres_drift() -> None:
    """Add one stale row so the next refresh must delete keys absent from config."""

    with _connect_postgres() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO dims.servers (server_id, region, capacity) "
                "VALUES ('__verify_stale__', 'stale-region', 1) "
                "ON CONFLICT (server_id) DO NOTHING"
            )


def _require_services() -> None:
    containers = ("kafka", "minio", "postgres", "spark-master", "spark-worker")
    result = _run(
        [
            "docker",
            "inspect",
            "-f",
            "{{.State.Running}}",
            *containers,
        ],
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


def _run_loader(scenario: Path, log_path: Path) -> None:
    result = _run(
        [
            sys.executable,
            str(ROOT / "scripts" / "load_dims_postgres.py"),
            "--config",
            str(scenario),
        ],
        timeout=180,
    )
    log_path.write_text(
        (result.stdout or "") + (result.stderr or ""), encoding="utf-8"
    )


def _run_sync(log_path: Path) -> dict[str, Any]:
    result = _run(["bash", "scripts/sync_dims.sh"], timeout=600)
    output = (result.stdout or "") + (result.stderr or "")
    log_path.write_text(output, encoding="utf-8")
    payloads = [
        line.split(DIM_SYNC_MARKER, 1)[1]
        for line in output.splitlines()
        if DIM_SYNC_MARKER in line
    ]
    if not payloads:
        raise VerificationError(f"dimension sync produced no summary; see {log_path}")
    try:
        return json.loads(payloads[-1])
    except json.JSONDecodeError as exc:
        raise VerificationError(f"invalid dimension sync summary: {exc}") from exc


def _spark_reconcile_command(*, snapshot_id: str) -> list[str]:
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
        "/opt/app/spark/verification/run_dimension_reconciliation.py",
        "--snapshot-id",
        snapshot_id,
    ]


def _reconcile_dimensions(
    snapshot_id: str, *, log_path: Path, timeout: float = 600
) -> dict[str, Any]:
    result = _run(
        _spark_reconcile_command(snapshot_id=snapshot_id),
        timeout=timeout,
        check=False,
    )
    output = (result.stdout or "") + (result.stderr or "")
    log_path.write_text(output, encoding="utf-8")
    payloads = [
        line.split(DIM_RECONCILIATION_MARKER, 1)[1]
        for line in output.splitlines()
        if DIM_RECONCILIATION_MARKER in line
    ]
    if result.returncode != 0 or not payloads:
        raise VerificationError(
            f"Spark dimension reconciliation failed with code "
            f"{result.returncode}; see {log_path}\n{output[-4000:]}"
        )
    try:
        return json.loads(payloads[-1])
    except json.JSONDecodeError as exc:
        raise VerificationError(
            f"invalid Spark dimension reconciliation output: {exc}"
        ) from exc


def compare_dimension_reconciliation(
    result: Mapping[str, Any],
    *,
    expected_counts: Mapping[str, int],
    expected_checksums: Mapping[str, str],
    previous_raw_counts: Mapping[str, int] | None = None,
) -> list[str]:
    errors: list[str] = []
    dimensions = result.get("dimensions", {})
    for table in TABLE_ORDER:
        want = expected_counts[table]
        report = dimensions.get(table)
        if not isinstance(report, Mapping):
            errors.append(f"missing reconciliation report for dims.{table}")
            continue
        if not report.get("raw_schema_ok"):
            errors.append(f"bronze raw dim_{table}: schema mismatch")
        if int(report.get("raw_snapshot_count", -1)) != want:
            errors.append(
                f"bronze raw dim_{table}: snapshot rows "
                f"{report.get('raw_snapshot_count')} != expected {want}"
            )
        if int(report.get("raw_snapshot_distinct_keys", -1)) != want:
            errors.append(
                f"bronze raw dim_{table}: snapshot distinct keys "
                f"{report.get('raw_snapshot_distinct_keys')} != {want}"
            )
        if previous_raw_counts is not None:
            expected_raw_total = previous_raw_counts.get(table, 0) + want
            if int(report.get("raw_count", -1)) != expected_raw_total:
                errors.append(
                    f"bronze raw dim_{table}: total rows "
                    f"{report.get('raw_count')} != expected {expected_raw_total}"
                )
        if not report.get("silver_schema_ok"):
            errors.append(f"silver dim_{table}: schema mismatch")
        if int(report.get("silver_count", -1)) != want:
            errors.append(
                f"silver dim_{table}: count {report.get('silver_count')} "
                f"!= expected {want}"
            )
        if int(report.get("silver_distinct_keys", -1)) != want:
            errors.append(
                f"silver dim_{table}: distinct keys "
                f"{report.get('silver_distinct_keys')} != expected {want}"
            )
        if int(report.get("silver_null_keys", -1)) != 0:
            errors.append(f"silver dim_{table}: contains null primary keys")
        if int(report.get("silver_duplicate_keys", -1)) != 0:
            errors.append(f"silver dim_{table}: contains duplicate primary keys")
        actual_checksum = str(report.get("silver_key_checksum", ""))
        if actual_checksum != expected_checksums[table]:
            errors.append(
                f"silver dim_{table}: key checksum {actual_checksum} != "
                f"expected {expected_checksums[table]}"
            )

    enrichment = result.get("enrichment", {})
    for event_table, report in enrichment.items():
        if not isinstance(report, Mapping):
            errors.append(f"{event_table}: invalid enrichment report")
            continue
        rows = int(report.get("rows", -1))
        enriched = int(report.get("enriched_rows", -1))
        if rows > 0 and enriched != rows:
            errors.append(
                f"{event_table}: dimension join changed row count "
                f"{rows} -> {enriched}"
            )
        for check, value in report.items():
            if check.startswith("unmatched_") and int(value) != 0:
                errors.append(
                    f"{event_table}: {check} = {value} (expected 0)"
                )
    return errors


def _check_counts(
    actual: Mapping[str, int],
    expected: Mapping[str, int],
    *,
    label: str,
) -> list[str]:
    return [
        f"{label} {table}: count {actual.get(table)} != expected {expected[table]}"
        for table in TABLE_ORDER
        if int(actual.get(table, -1)) != expected[table]
    ]


def _print_summary(
    result: Mapping[str, Any],
    counts: Mapping[str, int],
    *,
    label: str,
) -> None:
    _log(f"  {label}:")
    dimensions = result["dimensions"]
    for table in TABLE_ORDER:
        report = dimensions[table]
        _log(
            f"    dim_{table}: postgres/silver={counts[table]} rows, "
            f"raw snapshots={report.get('raw_snapshot_count', 0)}, "
            f"raw total={report.get('raw_count', 0)}, "
            f"silver checksum={str(report.get('silver_key_checksum', ''))[:12]}..."
        )
    enrichment = result.get("enrichment", {})
    if enrichment:
        for event_table, report in enrichment.items():
            sample = report.get("sample") or []
            _log(
                f"    join {event_table}: rows={report.get('rows')}, "
                f"enriched={report.get('enriched_rows')}, "
                f"sample={sample[0] if sample else '{}'}"
            )
    else:
        _log("    join checks: no Silver event tables present; skipped")


def run(args: argparse.Namespace) -> None:
    _load_dotenv()
    scenario = Path(args.config).resolve()
    work_dir = Path(args.work_dir).resolve()
    if work_dir == ROOT or work_dir == ROOT.parent or work_dir == Path("/"):
        raise VerificationError(f"unsafe work directory: {work_dir}")
    work_dir.mkdir(parents=True, exist_ok=True)

    _log("Step 6: checking local stack and generating expected dimensions")
    _require_services()
    config = load_config(scenario)
    expected_counts, expected_checksums, expected_rows = expected_dimension_state(
        config
    )
    _log(
        f"  scenario {scenario.name}: "
        + ", ".join(f"{name}={count}" for name, count in expected_counts.items())
    )

    _log("Step 6: loading and verifying Postgres dimensions")
    _run_loader(scenario, work_dir / "load-dims-1.log")
    pg_counts, pg_checksums = postgres_dimension_state(expected_rows)
    errors = _check_counts(pg_counts, expected_counts, label="postgres")
    if pg_checksums != expected_checksums:
        errors.append("postgres dimension key checksums differ from generator")
    if errors:
        raise _format_failure("Postgres dimension check failed", errors)

    _log("Step 6: snapshotting Postgres dimensions into Delta")
    sync_one = _run_sync(work_dir / "sync-dims-1.log")
    errors = _check_counts(sync_one.get("counts", {}), expected_counts, label="sync")
    if errors:
        raise _format_failure("first dimension snapshot failed", errors)
    reconcile_one = _reconcile_dimensions(
        sync_one["snapshot_id"], log_path=work_dir / "reconcile-dims-1.log"
    )
    errors = compare_dimension_reconciliation(
        reconcile_one,
        expected_counts=expected_counts,
        expected_checksums=expected_checksums,
    )
    if errors:
        raise _format_failure("first dimension reconciliation failed", errors)
    _print_summary(reconcile_one, expected_counts, label="snapshot 1")

    _log("Step 6: rerunning load and sync to verify idempotency")
    _inject_postgres_drift()
    _run_loader(scenario, work_dir / "load-dims-2.log")
    pg_counts, pg_checksums = postgres_dimension_state(expected_rows)
    errors = _check_counts(pg_counts, expected_counts, label="postgres rerun")
    if pg_checksums != expected_checksums:
        errors.append("postgres rerun key checksums differ from generator")
    if errors:
        raise _format_failure("Postgres rerun check failed", errors)

    sync_two = _run_sync(work_dir / "sync-dims-2.log")
    errors = _check_counts(sync_two.get("counts", {}), expected_counts, label="sync rerun")
    if sync_two.get("snapshot_id") == sync_one.get("snapshot_id"):
        errors.append("rerun reused the previous snapshot_id")
    if errors:
        raise _format_failure("second dimension snapshot failed", errors)
    reconcile_two = _reconcile_dimensions(
        sync_two["snapshot_id"], log_path=work_dir / "reconcile-dims-2.log"
    )
    errors = compare_dimension_reconciliation(
        reconcile_two,
        expected_counts=expected_counts,
        expected_checksums=expected_checksums,
        previous_raw_counts={
            table: int(
                reconcile_one["dimensions"][table].get("raw_count", 0)
            )
            for table in TABLE_ORDER
        },
    )
    if errors:
        raise _format_failure("second dimension reconciliation failed", errors)
    _print_summary(reconcile_two, expected_counts, label="snapshot 2")

    total = sum(expected_counts.values())
    _log(
        f"PASS: Step 6 matched {total} dimension rows across Postgres, "
        "Bronze snapshots and Silver current tables"
    )
    for event_table, report in reconcile_two.get("enrichment", {}).items():
        _log(
            f"  join verified for {event_table}: "
            f"{report.get('rows')} rows, no row multiplication or unmatched keys"
        )


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Verify Postgres and Delta dimension loading end to end."
    )
    parser.add_argument(
        "--config",
        default=str(DEFAULT_SCENARIO),
        help=(
            "Scenario matching the dimensions to load and verify. Defaults to "
            "the deterministic Step 5/6 fixture."
        ),
    )
    parser.add_argument("--work-dir", default=str(DEFAULT_WORK_DIR))
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        run(args)
    except VerificationError as exc:
        print(f"FAIL: {exc}")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
