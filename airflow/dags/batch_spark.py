"""Shared SparkSubmit configuration for batch DAGs."""

from __future__ import annotations

import os

from airflow.providers.apache.spark.operators.spark_submit import (
    SparkSubmitOperator,
)

SPARK_PACKAGES = (
    "io.delta:delta-spark_2.13:4.3.0,"
    "org.apache.hadoop:hadoop-aws:3.4.1"
)


def batch_spark_operator(
    *,
    task_id: str,
    application: str,
    name: str,
    application_args: list[str] | None = None,
) -> SparkSubmitOperator:
    """Build a SparkSubmitOperator pointed at the local Spark master."""

    return SparkSubmitOperator(
        task_id=task_id,
        conn_id="spark_default",
        application=application,
        name=name,
        application_args=application_args or [],
        packages=SPARK_PACKAGES,
        executor_memory="1g",
        executor_cores=1,
        total_executor_cores=1,
        env_vars={"PYTHONPATH": "/opt/jobs"},
        conf={
            "spark.jars.ivy": "/ivy",
            "spark.driver.host": "airflow-scheduler",
            "spark.driver.bindAddress": "0.0.0.0",
            "spark.driverEnv.PYTHONPATH": "/opt/jobs",
            "spark.executorEnv.PYTHONPATH": "/opt/app",
            "spark.sql.shuffle.partitions": "4",
            "spark.sql.extensions": (
                "io.delta.sql.DeltaSparkSessionExtension"
            ),
            "spark.sql.catalog.spark_catalog": (
                "org.apache.spark.sql.delta.catalog.DeltaCatalog"
            ),
            "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
            "spark.hadoop.fs.s3a.access.key": os.environ[
                "MINIO_ROOT_USER"
            ],
            "spark.hadoop.fs.s3a.secret.key": os.environ[
                "MINIO_ROOT_PASSWORD"
            ],
            "spark.hadoop.fs.s3a.path.style.access": "true",
            "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
            "spark.hadoop.fs.s3a.impl": (
                "org.apache.hadoop.fs.s3a.S3AFileSystem"
            ),
        },
    )
