#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
set -a
source "$ROOT/.env"
set +a

JOB_PATH="${1:?usage: spark_submit.sh <job-path> [args...]}"
shift

KAFKA_PACKAGE="org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4"
DELTA_LAKE_PACKAGES="io.delta:delta-spark_2.13:4.3.0,org.apache.hadoop:hadoop-aws:3.4.1"
if [[ "${SPARK_INCLUDE_KAFKA:-1}" == "1" ]]; then
  DEFAULT_PACKAGES="$KAFKA_PACKAGE,$DELTA_LAKE_PACKAGES"
else
  DEFAULT_PACKAGES="$DELTA_LAKE_PACKAGES"
fi
PACKAGES="${SPARK_PACKAGES:-$DEFAULT_PACKAGES}"
if [[ -n "${SPARK_EXTRA_PACKAGES:-}" ]]; then
  PACKAGES="${PACKAGES},${SPARK_EXTRA_PACKAGES}"
fi

exec docker exec \
  -e PYSPARK_DRIVER_PYTHON=/opt/venv/bin/python \
  -e PYSPARK_PYTHON=/opt/venv/bin/python \
  -e POSTGRES_USER="${POSTGRES_USER:-postgres}" \
  -e POSTGRES_PASSWORD="${POSTGRES_PASSWORD:-}" \
  -e POSTGRES_DB="${POSTGRES_DB:-game}" \
  spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages "$PACKAGES" \
  --conf spark.jars.ivy=/ivy \
  --conf spark.driver.host=spark-master \
  --conf spark.cores.max=2 \
  --conf spark.executor.cores=1 \
  --conf spark.executor.memory=1g \
  --conf spark.sql.shuffle.partitions=4 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key="$MINIO_ROOT_USER" \
  --conf spark.hadoop.fs.s3a.secret.key="$MINIO_ROOT_PASSWORD" \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  "$JOB_PATH" "$@"
