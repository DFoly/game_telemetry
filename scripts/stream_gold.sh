#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
set -a
source "$ROOT/.env"
set +a

TARGET="${TARGET:-}"
ONCE="${ONCE:-0}"
WATERMARK_DELAY="${WATERMARK_DELAY:-}"
TRIGGER_INTERVAL="${TRIGGER_INTERVAL:-}"
STARTING_VERSION="${STARTING_VERSION:-}"
WINDOW_DURATION="${WINDOW_DURATION:-}"
FEATURE_WINDOW="${FEATURE_WINDOW:-}"
SNAPSHOT_INTERVAL_SECONDS="${SNAPSHOT_INTERVAL_SECONDS:-}"
MIN_DAMAGE_EVENTS="${MIN_DAMAGE_EVENTS:-}"
AIM_ACCURACY_THRESHOLD="${AIM_ACCURACY_THRESHOLD:-}"
AIM_HEADSHOT_RATE_THRESHOLD="${AIM_HEADSHOT_RATE_THRESHOLD:-}"
REACTION_TIME_THRESHOLD_MS="${REACTION_TIME_THRESHOLD_MS:-}"
INFO_PRE_AIM_RATIO_THRESHOLD="${INFO_PRE_AIM_RATIO_THRESHOLD:-}"
MIN_REPORTS="${MIN_REPORTS:-}"

ARGS=()
if [[ -n "$TARGET" ]]; then
  ARGS+=(--target "$TARGET")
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
if [[ -n "$WINDOW_DURATION" ]]; then
  ARGS+=(--window-duration "$WINDOW_DURATION")
fi
if [[ -n "$FEATURE_WINDOW" ]]; then
  ARGS+=(--feature-window "$FEATURE_WINDOW")
fi
if [[ -n "$SNAPSHOT_INTERVAL_SECONDS" ]]; then
  ARGS+=(--snapshot-interval-seconds "$SNAPSHOT_INTERVAL_SECONDS")
fi
if [[ -n "$MIN_DAMAGE_EVENTS" ]]; then
  ARGS+=(--min-damage-events "$MIN_DAMAGE_EVENTS")
fi
if [[ -n "$AIM_ACCURACY_THRESHOLD" ]]; then
  ARGS+=(--aim-accuracy-threshold "$AIM_ACCURACY_THRESHOLD")
fi
if [[ -n "$AIM_HEADSHOT_RATE_THRESHOLD" ]]; then
  ARGS+=(--aim-headshot-rate-threshold "$AIM_HEADSHOT_RATE_THRESHOLD")
fi
if [[ -n "$REACTION_TIME_THRESHOLD_MS" ]]; then
  ARGS+=(--reaction-time-threshold-ms "$REACTION_TIME_THRESHOLD_MS")
fi
if [[ -n "$INFO_PRE_AIM_RATIO_THRESHOLD" ]]; then
  ARGS+=(--info-pre-aim-ratio-threshold "$INFO_PRE_AIM_RATIO_THRESHOLD")
fi
if [[ -n "$MIN_REPORTS" ]]; then
  ARGS+=(--min-reports "$MIN_REPORTS")
fi

SPARK_INCLUDE_KAFKA=0 \
  SPARK_EXTRA_PACKAGES=org.postgresql:postgresql:42.7.4 \
  exec bash "$ROOT/scripts/spark_submit.sh" \
  /opt/app/spark/streaming/run_gold.py "${ARGS[@]}"
