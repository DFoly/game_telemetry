# Next Steps: Game Telemetry Platform

The next step is to commit the generator work. After that, build the ingestion path in this order: topics, schemas, bronze, silver, gold, then batch, serving and hardening. Each step lists a done-when check.

## Step 0: Lock in the generator

1. Commit the backfill/replay CLI, smoke validation and tests. Tag the commit, for example `generator-v0`.
2. Write the first ADRs: deterministic `event_id` with at-least-once duplicates, and `ingest_time` as the Kafka record timestamp.

## Step 1: Create the topics explicitly

1. Add a `make topics` script for the six topics (`session_events`, `match_events`, `gameplay_events`, `purchases`, `reports`, `server_metrics`). Set partition counts and retention, plus a `dlq` topic.
2. Turn off auto-creation on the broker.
3. Done when the generator publishes to those topics and the counts match.

Status: done. `make topics` (and `make topics CHECK=1`) manages the contract in
`scripts/manage_topics.py`; `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false` is set in
`compose/core.yml`.

## Step 2: Define shared schemas in Spark

1. Create a module in `spark/` with the envelope schema and one payload schema per topic. Mirror the Pydantic models.
2. Add a small parser that returns a parsed row, or a raw string plus an error reason.
3. Write unit tests against generator samples, including the malformed and `new_field` cases.

## Step 3: Bronze ingestion

1. Build one streaming job, parameterized by topic, that reads Kafka and keeps the raw value, key, topic, partition, offset and Kafka timestamp.
2. Write append-only Delta to `s3a://bronze/<topic>`, with one checkpoint per topic under `s3a://checkpoints/`.
3. Parse the envelope and payload. Send records that fail strict parsing to a DLQ Delta table and the `dlq` topic.
4. Add `make stream-bronze`.
5. Done when row counts in bronze plus the DLQ equal the events produced, duplicates included.

## Step 4: Verify with the file backfill path

1. Run `simulate` with the file sink, then `replay-dump` into Kafka.
2. Compare bronze counts and checksums against the dump. This tests replay and offset recovery.
3. Kill the stream mid-run and restart it. Confirm no data loss and that duplicates are the only extra rows.

## Step 5: Silver layer

1. Deduplicate by `event_id` using deterministic in-batch deduplication and Delta `MERGE`. Set the watermark on `event_time`, sized from the generator's late-data settings.
2. Add validation rules (non-negative values, required fields) and route failures to the DLQ.
3. Write one silver table per topic, partitioned by event date.
4. Test with `--noise` on. Done when silver has zero duplicate `event_id` values.

Status: done (2026-12-28). Silver reads Bronze Delta tables per topic with
checkpoints at `s3a://checkpoints/silver/<topic>`, writes typed flattened
tables at `s3a://silver/<topic>` partitioned by `dt` (`DATE` from UTC
`event_time`), and uses deterministic `row_number` dedup plus Delta `MERGE`
(`WHEN NOT MATCHED THEN INSERT`) on `event_id`. Existing IDs are ignored before
late classification; the persisted Silver max `event_time` minus the
configurable watermark delay (default `2 hours`) sends new late IDs to
per-topic quarantine tables at `s3a://silver/_dlq/<topic>` with shared schema
and `failed_stage` values `parse`, `validation`, and `late`. Silver-only
validation adds `ingest_time >= event_time` and server-metrics capacity and
occupancy invariants. Failures publish to Kafka `dlq` only after quarantine
Delta writes succeed. `make stream-silver` and `make verify-silver` provide the
commands; the verifier's deterministic noisy fixture (including duplicate,
malformed, schema-changed, crafted validation, and crafted late records)
passed with 4,248 unique Silver records, zero duplicate IDs, and exact
quarantine/DLQ reconciliation. See [silver-ingestion.md](silver-ingestion.md).

## Step 6: Dimensions into Postgres

1. Write a script that loads players, devices, game modes and servers from the generator into Postgres. Use a `game` database with an init SQL file.
2. Join silver to the dimensions, for example for region and plan enrichment.
3. Defer Debezium CDC until this works, because a static load comes first.

Status: done (2026-12-28). Postgres `game.dims` contains `players`, `devices`,
`game_modes` (composite key `game_id, mode`) and `servers`, created by
`scripts/postgres_dims_schema.sql` and populated by the deterministic
`scripts/load_dims_postgres.py` loader (hidden `PlayerTruth` excluded).
`scripts/sync_dims.sh` / `spark/batch/sync_dims.py` snapshot the tables over
JDBC into append-only `s3a://bronze/dim_*` snapshots and current-state
`s3a://silver/dim_*` tables. Enrichment joins are verified by
`make verify-dims`; raw Bronze dimensions remain available for the later
Debezium CDC migration. See [dimensions.md](dimensions.md).

## Step 7: Gold streaming metrics

1. One-minute windows for concurrent users, queue-time p95, server health and active matches.
2. Anti-cheat features per player: headshot rate, reaction time, accuracy, `pre_aimed` ratio, and report counts. Combine them into rule-based flags.
3. Write to Delta and to Postgres through `foreachBatch` upserts.

## Step 8: Serving and dashboards

1. Add Grafana to compose, with Postgres as the data source.
2. Build panels for CCU by region, queue p95, server health, revenue, and flagged players.
3. Run the generator at `--speed 1` with `--start now` so the dashboard moves.

## Step 9: Airflow batch

1. Replace the smoke DAG with hourly compaction and optimization.
2. Add daily gold rebuilds from silver: retention, ARPU, refund rates and matchmaking quality.
3. Add quality gates and a reconciliation job that compares batch results with streaming estimates.
4. Add a backfill DAG that takes a date range.

## Step 10: Evaluate anti-cheat

Join flagged players to the hidden `PlayerTruth` table and compute precision and recall by `cheater_type` (`aim` vs `info`). Tune thresholds, and write the results up as an ADR.

## Step 11: Observability

Fill in `observability.yml` with Prometheus and Grafana. Track Kafka consumer lag, stream batch duration and input rate, Airflow SLA misses, and data freshness.

## Step 12: Hardening and chaos

1. Add Schema Registry and Debezium CDC for the dimensions.
2. Move to a 3-broker Kafka with RF=3 and `min.insync.replicas=2`. Add TLS or SASL and PII handling.
3. Run the failure experiments: broker and worker kills, a late-data flood, schema-breaking changes, hot-key skew and a load spike.
4. Write each result as an ADR, then finish the README for interviews.

## Milestones

| Milestone | Steps | Outcome |
| --- | --- | --- |
| A | 1 to 4 | Recoverable bronze layer |
| B | 5 to 8 | End-to-end live dashboard |
| C | 9 to 10 | Batch and an evaluated anti-cheat rules engine |
| D | 11 to 12 | Production-style story |