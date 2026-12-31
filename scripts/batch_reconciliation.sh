#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
set -a
source "$ROOT/.env"
set +a

START_DATE="${START_DATE:-}"
END_DATE="${END_DATE:-}"
GOLD_ROOT="${GOLD_ROOT:-}"
TOLERANCE="${TOLERANCE:-}"
if [[ -z "$START_DATE" || -z "$END_DATE" ]]; then
  echo "usage: START_DATE=YYYY-MM-DD END_DATE=YYYY-MM-DD $0" >&2
  exit 2
fi

ARGS=(--start-date "$START_DATE" --end-date "$END_DATE")
if [[ -n "$GOLD_ROOT" ]]; then
  ARGS+=(--gold-root "$GOLD_ROOT")
fi
if [[ -n "$TOLERANCE" ]]; then
  ARGS+=(--tolerance "$TOLERANCE")
fi

SPARK_INCLUDE_KAFKA=0 \
  exec bash "$ROOT/scripts/spark_submit.sh" \
  /opt/app/spark/batch/run_batch_reconciliation.py "${ARGS[@]}"
