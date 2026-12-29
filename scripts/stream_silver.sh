#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
set -a
source "$ROOT/.env"
set +a

TOPIC="${TOPIC:-}"
ONCE="${ONCE:-0}"
WATERMARK_DELAY="${WATERMARK_DELAY:-}"
TRIGGER_INTERVAL="${TRIGGER_INTERVAL:-}"
STARTING_VERSION="${STARTING_VERSION:-}"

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

exec bash "$ROOT/scripts/spark_submit.sh" \
  /opt/app/spark/streaming/run_silver.py "${ARGS[@]}"
