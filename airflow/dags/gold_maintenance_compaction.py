"""Hourly Delta compaction, optimization, and safe vacuum."""

from __future__ import annotations

from datetime import UTC, datetime

from airflow.sdk import DAG

from batch_spark import batch_spark_operator

with DAG(
    dag_id="gold_maintenance_compaction",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule="0 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["batch", "maintenance"],
) as dag:
    run_maintenance = batch_spark_operator(
        task_id="optimize_and_vacuum",
        application="/opt/jobs/batch/run_maintenance.py",
        name="airflow-maintenance",
    )
