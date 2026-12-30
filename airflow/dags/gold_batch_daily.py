"""Daily batch Gold rebuild, quality gates, and streaming reconciliation."""

from __future__ import annotations

from datetime import UTC, datetime

from airflow.sdk import DAG

from batch_spark import batch_spark_operator

with DAG(
    dag_id="gold_batch_daily",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["batch", "gold"],
) as dag:
    rebuild_batch_gold = batch_spark_operator(
        task_id="rebuild_batch_gold",
        application="/opt/jobs/batch/run_batch_gold.py",
        name="airflow-batch-gold",
        application_args=[
            "--start-date",
            "{{ ds }}",
            "--end-date",
            "{{ ds }}",
        ],
    )
    quality_gates = batch_spark_operator(
        task_id="quality_gates",
        application="/opt/jobs/batch/run_batch_quality.py",
        name="airflow-batch-quality",
        application_args=[
            "--start-date",
            "{{ ds }}",
            "--end-date",
            "{{ ds }}",
            "--scope",
            "batch",
        ],
    )
    reconcile_streaming_batch = batch_spark_operator(
        task_id="reconcile_streaming_batch",
        application="/opt/jobs/batch/run_batch_reconciliation.py",
        name="airflow-batch-reconciliation",
        application_args=[
            "--start-date",
            "{{ ds }}",
            "--end-date",
            "{{ ds }}",
        ],
    )
    verify_reconciliation = batch_spark_operator(
        task_id="verify_reconciliation",
        application="/opt/jobs/batch/run_batch_quality.py",
        name="airflow-batch-reconciliation-gate",
        application_args=[
            "--start-date",
            "{{ ds }}",
            "--end-date",
            "{{ ds }}",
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
