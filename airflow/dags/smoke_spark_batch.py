import os
from datetime import datetime

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import DAG

with DAG(
    dag_id="smoke_spark_batch",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["smoke"],
) as dag:
    SparkSubmitOperator(
        task_id="run_smoke_batch",
        conn_id="spark_default",
        application="/opt/jobs/batch/smoke_batch.py",
        name="airflow-smoke-batch",
        packages="io.delta:delta-spark_2.13:4.3.0,org.apache.hadoop:hadoop-aws:3.4.1",
        executor_memory="1g",
        executor_cores=1,
        total_executor_cores=1,
        conf={
            "spark.jars.ivy": "/ivy",
            "spark.driver.host": "airflow-scheduler",
            "spark.driver.bindAddress": "0.0.0.0",
            "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
            "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
            "spark.hadoop.fs.s3a.access.key": os.environ["MINIO_ROOT_USER"],
            "spark.hadoop.fs.s3a.secret.key": os.environ["MINIO_ROOT_PASSWORD"],
            "spark.hadoop.fs.s3a.path.style.access": "true",
            "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
            "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        },
    )