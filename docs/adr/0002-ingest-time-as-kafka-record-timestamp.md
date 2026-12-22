# 0002: Separate `event_time` and `ingest_time`, with `ingest_time` as Kafka Timestamp

## Status
Accepted (2026-12-22)

## Context
Game clients (especially mobile and console) can buffer telemetry offline and flush it minutes or hours late, and client clocks can drift. If a pipeline relies on a single timestamp, it cannot simultaneously answer "when did the player act?" and "how long did the event take to arrive?"

In addition, Kafka uses record timestamps for log retention, time-based offset lookups (`offsetsForTimes`), and consumer lag diagnostics.

## Decision
1. Every event envelope includes two timezone-aware ISO-8601 UTC timestamps:
   - `event_time`: when the event occurred in the game.
   - `ingest_time`: when the event entered the pipeline, incorporating simulated delivery delay, late flushes (up to 3600s in the demo scenario), and ±2s clock skew clamped so `ingest_time >= event_time`.
2. The Kafka record timestamp is set to `ingest_time`.
3. Spark Structured Streaming watermarks, windowed aggregations (1-minute CCU, queue-time p95), and table date partitions (`dt=YYYY-MM-DD`) are driven by `event_time`.
4. `ingest_time` is preserved in Bronze and Silver to measure end-to-end latency, late-data distributions, and SLA compliance.

## Alternatives considered
- **Using `event_time` as the Kafka record timestamp:** Makes Kafka retention and time-based offset lookups sensitive to late-arriving data; a very late event could be immediately eligible for log deletion if it exceeds topic retention.
- **Using broker `LogAppendTime` only:** Loses visibility into producer-side queuing and makes deterministic file-dump replays harder to reproduce with consistent timestamps.

## Consequences
- **Accurate business metrics:** Windowed metrics and daily partitions reflect when gameplay actually happened, not when a batch of buffered events arrived.
- **Predictable Kafka operations:** Retention and replay windows align with pipeline arrival time rather than client clock behavior.
- **Streaming vs. batch drift:** Events arriving later than the Spark watermark are dropped from live streaming windows and only appear after the Airflow batch rebuild. Measuring this drift becomes an explicit reconciliation check.