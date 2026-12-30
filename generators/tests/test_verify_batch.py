"""Pure tests for Step 9 batch verification helpers and DAG contracts."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from scripts import verify_batch as verify
from spark.batch.batch_gold_model import (
    BATCH_GOLD_TABLES,
    MATCHMAKING_QUALITY_DAILY_TABLE,
    MONETIZATION_DAILY_TABLE,
    RETENTION_COHORTS_TABLE,
    STREAMING_BATCH_RECONCILIATION_TABLE,
)

ROOT = Path(__file__).resolve().parents[2]


def _result() -> dict[str, Any]:
    tables: dict[str, Any] = {}
    for table in BATCH_GOLD_TABLES:
        tables[table] = {
            "exists": True,
            "schema_ok": True,
            "columns": [],
            "expected_columns_ok": True,
            "forbidden_columns": [],
            "count": 1,
            "total_count": 1,
            "rows_outside_range": 0,
            "expected_count": 1,
            "distinct_keys": 1,
            "null_keys": 0,
            "duplicate_keys": 0,
            "key_checksum": "a" * 64,
            "expected_key_checksum": "a" * 64,
            "row_checksum": "b" * 64,
            "missing_keys": 0,
            "extra_keys": 0,
            "value_mismatches": 0,
            "sample_mismatches": [],
            "values_match": True,
        }
    tables[MONETIZATION_DAILY_TABLE]["totals"] = dict(
        verify.KNOWN_FIXTURE_MONETIZATION_TOTALS
    )
    tables[RETENTION_COHORTS_TABLE]["totals"] = {"cohort_players": 80}
    tables[MATCHMAKING_QUALITY_DAILY_TABLE]["totals"] = {
        "queue_joined": 100,
        "matches_found": 10,
        "matches_started": 10,
        "matches_ended": 10,
        "queue_time_samples": 10,
    }
    tables[STREAMING_BATCH_RECONCILIATION_TABLE]["count"] = 7
    tables[STREAMING_BATCH_RECONCILIATION_TABLE][
        "expected_count"
    ] = 7
    tables[STREAMING_BATCH_RECONCILIATION_TABLE][
        "distinct_keys"
    ] = 7
    tables[STREAMING_BATCH_RECONCILIATION_TABLE][
        "failed_reconciliation"
    ] = 0
    return {"tables": tables}


def test_compare_batch_verification_accepts_valid_result() -> None:
    result = _result()
    assert verify.compare_batch_verification(result) == []
    assert verify.fixture_value_errors(result) == []


def test_compare_batch_verification_reports_schema_value_and_key_errors() -> None:
    result = _result()
    monetization = result["tables"][MONETIZATION_DAILY_TABLE]
    monetization["schema_ok"] = False
    monetization["values_match"] = False
    monetization["missing_keys"] = 2
    monetization["rows_outside_range"] = 1
    monetization["forbidden_columns"] = ["cheater_type"]
    reconciliation = result["tables"][STREAMING_BATCH_RECONCILIATION_TABLE]
    reconciliation["duplicate_keys"] = 1
    reconciliation["failed_reconciliation"] = 3
    retention = result["tables"][RETENTION_COHORTS_TABLE]
    retention["key_checksum"] = "c" * 64

    errors = verify.compare_batch_verification(result)
    joined = "\n".join(errors)
    assert "gold.monetization_daily: schema mismatch" in joined
    assert "gold.monetization_daily: values differ" in joined
    assert "gold.monetization_daily: hidden truth columns" in joined
    assert "gold.monetization_daily: 1 rows outside requested range" in joined
    assert "gold.retention_cohorts: key checksum" in joined
    assert "gold.streaming_batch_reconciliation: 1 duplicate keys" in joined
    assert "3 reconciliation rows failed" in joined

    result["tables"][RETENTION_COHORTS_TABLE]["exists"] = False
    errors = verify.compare_batch_verification(result)
    assert any(
        "gold.retention_cohorts: table does not exist" in error
        for error in errors
    )


def test_fixture_value_errors_detect_changed_totals() -> None:
    result = _result()
    result["tables"][MONETIZATION_DAILY_TABLE]["totals"][
        "net_revenue_cents"
    ] = 1
    result["tables"][MATCHMAKING_QUALITY_DAILY_TABLE]["count"] = 2
    result["tables"][RETENTION_COHORTS_TABLE]["totals"][
        "cohort_players"
    ] = 0
    errors = verify.fixture_value_errors(result)
    joined = "\n".join(errors)
    assert "monetization net_revenue_cents 1 != expected 27641" in joined
    assert "expected one matchmaking daily row" in joined
    assert "expected non-zero cohort_players" in joined


def test_quality_reconciliation_and_maintenance_summaries() -> None:
    assert verify.quality_summary_errors(
        {"scope": "batch", "passed": True, "issues": []}, scope="batch"
    ) == []
    errors = verify.quality_summary_errors(
        {"scope": "all", "passed": False, "issues": ["bad row"]},
        scope="batch",
    )
    joined = "\n".join(errors)
    assert "quality scope" in joined
    assert "quality gates failed" in joined

    assert verify.reconciliation_summary_errors(
        {"rows": 7, "failed": 0}
    ) == []
    errors = verify.reconciliation_summary_errors(
        {"rows": 0, "failed": 2}
    )
    joined = "\n".join(errors)
    assert "reconciliation had 2 failed rows" in joined
    assert "wrote no rows" in joined

    assert verify.maintenance_errors(
        {"optimized": 30, "vacuum_retain_hours": 168}
    ) == []
    errors = verify.maintenance_errors(
        {"optimized": 0, "vacuum_retain_hours": 24}
    )
    joined = "\n".join(errors)
    assert "optimized no tables" in joined
    assert "below 168 hours" in joined


def test_batch_state_comparison_detects_changes() -> None:
    first = _result()
    second = _result()
    assert verify.compare_batch_state(first, second) == []
    second["tables"][MONETIZATION_DAILY_TABLE]["row_checksum"] = "c" * 64
    second["tables"][RETENTION_COHORTS_TABLE]["count"] = 2
    errors = verify.compare_batch_state(first, second)
    joined = "\n".join(errors)
    assert "gold.monetization_daily: rerun changed row_checksum" in joined
    assert "gold.retention_cohorts: rerun changed count" in joined


def test_s3_root_split_supports_buckets_and_prefixes() -> None:
    assert verify._split_s3_root("s3a://gold") == ("gold", "")
    assert verify._split_s3_root("s3a://gold/") == ("gold", "")
    assert verify._split_s3_root("s3a://gold/verify/") == (
        "gold",
        "verify/",
    )


def test_airflow_dag_files_and_schedules() -> None:
    dags_dir = ROOT / "airflow" / "dags"
    assert not (dags_dir / "smoke_spark_batch.py").exists()
    assert not (
        ROOT / "spark" / "batch" / "smoke_batch.py"
    ).exists()
    daily = (dags_dir / "gold_batch_daily.py").read_text(encoding="utf-8")
    assert 'dag_id="gold_batch_daily"' in daily
    assert 'schedule="0 2 * * *"' in daily
    for task in (
        "rebuild_batch_gold",
        "quality_gates",
        "reconcile_streaming_batch",
        "verify_reconciliation",
    ):
        assert task in daily
    assert "application_args=" in daily
    assert "arguments=[" not in daily
    backfill = (dags_dir / "gold_batch_backfill.py").read_text(
        encoding="utf-8"
    )
    assert 'dag_id="gold_batch_backfill"' in backfill
    assert "schedule=None" in backfill
    assert "dag_run.conf.get('start_date'" in backfill
    assert "dag_run.conf.get('end_date'" in backfill
    maintenance = (
        dags_dir / "gold_maintenance_compaction.py"
    ).read_text(encoding="utf-8")
    assert 'dag_id="gold_maintenance_compaction"' in maintenance
    assert 'schedule="0 * * * *"' in maintenance
