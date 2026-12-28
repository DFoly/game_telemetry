# 0001: Deterministic `event_id` and Silver-Layer Deduplication

## Status
Accepted (2026-12-22)

## Context
Distributed event pipelines operate under at-least-once delivery by default. Producer retries, network timeouts, and backfill replays can all emit the same logical event more than once. Without a stable identifier, downstream consumers cannot distinguish a retry from a genuinely new event, which corrupts counts, revenue, and anti-cheat metrics.

In this platform, the synthetic generator simulates at-least-once duplicates (re-emitting identical events after a delay) and supports file-dump replays into Kafka.

## Decision
1. Every event carries a deterministic `event_id` generated as a UUIDv5 from `(producer_id, topic, natural_key)`. Examples of natural keys include `<session_id>:heartbeat:<seq>`, `<match_id>:<player_id>:match_found`, and `<server_id>:<timestamp>`.
2. Retries, simulated duplicates, and backfill replays reuse the exact same `event_id`, Kafka key, wire payload, and Kafka timestamp.
3. The Bronze layer remains append-only and preserves duplicate records alongside Kafka metadata (`topic`, `partition`, `offset`, `timestamp`) for auditability and replay.
4. The Silver layer is responsible for deduplication on `event_id`, using deterministic in-batch deduplication plus Delta `MERGE` (`WHEN NOT MATCHED THEN INSERT`) on `event_id`. Streaming late classification uses a persisted high watermark on `event_time`; batch backfills converge on the same table contract.

## Alternatives considered
- **Random UUIDv4 per emission:** Simpler to generate, but retries and replays produce different IDs, forcing brittle composite-key deduplication downstream.
- **Kafka-only exactly-once semantics (EOS):** Idempotent producers and Kafka transactions prevent broker-side duplicates during a single producer session, but do not cover cross-session replays, file backfills, or Spark-to-Delta sink retries on their own.
- **Deduplicating in Bronze:** Breaks the raw, immutable audit log and makes it harder to debug upstream duplicate rates.

## Consequences
- **Idempotent reprocessing:** Replaying a file dump or restarting a failed Spark job is safe because Silver ignores existing `event_id` values before classifying new late candidates.
- **Natural-key discipline:** Every new event type must define a collision-free natural key; a poorly chosen key will silently collapse distinct events.
- **Watermark contract:** New `event_id` values older than the persisted Silver high watermark minus the configured allowance are routed to quarantine (`failed_stage=late`) instead of being dropped or merged.