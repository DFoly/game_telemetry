#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
set -a
source "$ROOT/.env"
set +a

K=/opt/kafka/bin
T=smoke-spark-$(date +%s)

docker exec kafka $K/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic "$T" --partitions 1 --replication-factor 1
for i in $(seq 1 10); do
  echo "{\"event_id\":\"e$i\",\"player_id\":\"p$i\",\"event_type\":\"login\",\"event_time\":\"2026-01-01T00:00:00Z\"}"
done | docker exec -i kafka $K/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic "$T"

bash "$ROOT/scripts/spark_submit.sh" /opt/jobs/streaming/smoke_stream.py "$T"

docker exec kafka $K/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic "$T" || true
