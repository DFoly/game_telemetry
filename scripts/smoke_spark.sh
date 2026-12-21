#!/usr/bin/env bash
set -euo pipefail
set -a; source .env; set +a

K=/opt/kafka/bin
T=smoke-spark-$(date +%s)

docker exec kafka $K/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic "$T" --partitions 1 --replication-factor 1
for i in $(seq 1 10); do
  echo "{\"event_id\":\"e$i\",\"player_id\":\"p$i\",\"event_type\":\"login\",\"event_time\":\"2026-01-01T00:00:00Z\"}"
done | docker exec -i kafka $K/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic "$T"

PKGS="org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4,io.delta:delta-spark_2.13:4.3.0,org.apache.hadoop:hadoop-aws:3.4.1"

docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages "$PKGS" \
  --conf spark.jars.ivy=/ivy \
  --conf spark.driver.host=spark-master \
  --conf spark.executor.memory=1g \
  --conf spark.executor.cores=1 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key="$MINIO_ROOT_USER" \
  --conf spark.hadoop.fs.s3a.secret.key="$MINIO_ROOT_PASSWORD" \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  /opt/jobs/streaming/smoke_stream.py "$T"

docker exec kafka $K/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic "$T" || true