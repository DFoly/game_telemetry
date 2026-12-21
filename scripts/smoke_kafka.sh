#!/usr/bin/env bash
set -euo pipefail
K=/opt/kafka/bin
T=smoke-$(date +%s)

docker exec kafka $K/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic "$T" --partitions 3 --replication-factor 1
seq 1 10 | docker exec -i kafka $K/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic "$T"
COUNT=$(docker exec kafka $K/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic "$T" --from-beginning --timeout-ms 8000 2>/dev/null | wc -l)
docker exec kafka $K/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic "$T"

if [ "$COUNT" -eq 10 ]; then echo "PASS: kafka produced and consumed 10 messages"; else echo "FAIL: got $COUNT messages"; exit 1; fi