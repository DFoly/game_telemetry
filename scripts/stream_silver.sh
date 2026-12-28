#!/usr/bin/env bash
set -euo pipefail
set -a
source .env
set +a

TOPIC="${TOPIC:-}"
ONCE="${ONCE:-0}"
WATERMARK_DELAY="${WATERMARK_DELAY:-}"
TRIGGER_INTERVAL="${TRIGGER_INTERVAL:-}"
STARTING_VERSION="${STARTING_VERSION:-}"
PACKAGES="org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4,io.delta:delta-spark_2.13:4.3.0,org.apache.hadoop:hadoop-aws:3.4.1"

ARGS=()
if [[ -n "$TOPIC" ]]; then
  ARGS+=(--topic "$TOPIC")
fi
if [[ "$ONCE" == "1" ]]; then
  ARGS+=(--once)
fi
if [[ -n "$WATERMARK_DELAY" ]]; then
  ARGS+=(--watermark-delay "$WATERMARK_DELAY")
fi
if [[ -n "$TRIGGER_INTERVAL" ]]; then
  ARGS+=(--trigger-interval "$TRIGGER_INTERVAL")
fi
if [[ -n "$STARTING_VERSION" ]]; then
  ARGS+=(--starting-version "$STARTING_VERSION")
fi

exec docker exec \
  -e PYSPARK_DRIVER_PYTHON=/opt/venv/bin/python \
  -e PYSPARK_PYTHON=/opt/venv/bin/python \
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
  /opt/app/spark/streaming/run_silver.py "${ARGS[@]}"
