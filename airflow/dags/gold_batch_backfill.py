"""Manual date-range backfill for batch Gold tables."""

from __future__ import annotations

from datetime import UTC, datetime

from airflow.sdk import DAG

from batch_spark import batch_spark_operator

_START = "{{ dag_run.conf.get('start_date', '') }}"
_END = "{{ dag_run.conf.get('end_date', '') }}"

with DAG(
    dag_id="gold_batch_backfill",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["batch", "gold", "backfill"],
) as dag:
    rebuild_batch_gold = batch_spark_operator(
        task_id="rebuild_batch_gold",
        application="/opt/jobs/batch/run_batch_gold.py",
        name="airflow-backfill-gold",
        application_args=[
            "--start-date",
            _START,
            "--end-date",
            _END,
        ],
    )
    quality_gates = batch_spark_operator(
        task_id="quality_gates",
        application="/opt/jobs/batch/run_batch_quality.py",
        name="airflow-backfill-quality",
        application_args=[
            "--start-date",
            _START,
            "--end-date",
            _END,
            "--scope",
            "batch",
        ],
    )
    reconcile_streaming_batch = batch_spark_operator(
        task_id="reconcile_streaming_batch",
        application="/opt/jobs/batch/run_batch_reconciliation.py",
        name="airflow-backfill-reconciliation",
        application_args=[
            "--start-date",
            _START,
            "--end-date",
            _END,
        ],
    )
    verify_reconciliation = batch_spark_operator(
        task_id="verify_reconciliation",
        application="/opt/jobs/batch/run_batch_quality.py",
        name="airflow-backfill-reconciliation-gate",
        application_args=[
            "--start-date",
            _START,
            "--end-date",
            _END,
            "--scope",
            "reconciliation",
        ],
    )

    (
        rebuild_batch_gold
        >> quality_gates
        >> reconcile_streaming_batch
        >> verify_reconciliation
    )
