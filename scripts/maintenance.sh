#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
set -a
source "$ROOT/.env"
set +a

BRONZE_ROOT="${BRONZE_ROOT:-}"
SILVER_ROOT="${SILVER_ROOT:-}"
GOLD_ROOT="${GOLD_ROOT:-}"
VACUUM_RETAIN_HOURS="${VACUUM_RETAIN_HOURS:-}"

ARGS=()
if [[ -n "$BRONZE_ROOT" ]]; then
  ARGS+=(--bronze-root "$BRONZE_ROOT")
fi
if [[ -n "$SILVER_ROOT" ]]; then
  ARGS+=(--silver-root "$SILVER_ROOT")
fi
if [[ -n "$GOLD_ROOT" ]]; then
  ARGS+=(--gold-root "$GOLD_ROOT")
fi
if [[ -n "$VACUUM_RETAIN_HOURS" ]]; then
  ARGS+=(--vacuum-retain-hours "$VACUUM_RETAIN_HOURS")
fi

SPARK_INCLUDE_KAFKA=0 \
  exec bash "$ROOT/scripts/spark_submit.sh" \
  /opt/app/spark/batch/run_maintenance.py "${ARGS[@]}"
