#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SPARK_INCLUDE_KAFKA=0 \
  SPARK_EXTRA_PACKAGES=org.postgresql:postgresql:42.7.4 \
  exec bash "$ROOT/scripts/spark_submit.sh" \
  /opt/app/spark/batch/run_sync_dims.py "$@"
