#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
set -a
source "$ROOT/.env"
set +a

TOPIC="${TOPIC:-}"
ONCE="${ONCE:-0}"
MAX_OFFSETS_PER_TRIGGER="${MAX_OFFSETS_PER_TRIGGER:-}"
TRIGGER_INTERVAL="${TRIGGER_INTERVAL:-}"

ARGS=()
if [[ -n "$TOPIC" ]]; then
  ARGS+=(--topic "$TOPIC")
fi
if [[ "$ONCE" == "1" ]]; then
  ARGS+=(--once)
fi
if [[ -n "$MAX_OFFSETS_PER_TRIGGER" ]]; then
  ARGS+=(--max-offsets-per-trigger "$MAX_OFFSETS_PER_TRIGGER")
fi
if [[ -n "$TRIGGER_INTERVAL" ]]; then
  ARGS+=(--trigger-interval "$TRIGGER_INTERVAL")
fi

exec bash "$ROOT/scripts/spark_submit.sh" \
  /opt/app/spark/streaming/run_bronze.py "${ARGS[@]}"
