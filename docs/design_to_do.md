# Next Steps: Game Telemetry Platform

Build the ingestion path in this order: topics, schemas, bronze, silver, gold, then batch, serving and hardening. Each step lists a done-when check. Steps 0–10 are **COMPLETED**; Step 11 is next.

## Step 0: Lock in the generator — COMPLETED

1. Commit the backfill/replay CLI, smoke validation and tests. Tag the commit, for example `generator-v0`.
2. Write the first ADRs: deterministic `event_id` with at-least-once duplicates, and `ingest_time` as the Kafka record timestamp.

Status: COMPLETED (with one outstanding item). The generator, backfill/replay
CLI, smoke validation and tests are committed, and ADRs 0001 and 0002 are
accepted. Deviation: no git tag exists yet (`git tag` is empty); create a
`generator-v0` tag on the generator commit when a release marker is wanted.

## Step 1: Create the topics explicitly — COMPLETED

1. Add a `make topics` script for the six topics (`session_events`, `match_events`, `gameplay_events`, `purchases`, `reports`, `server_metrics`). Set partition counts and retention, plus a `dlq` topic.
2. Turn off auto-creation on the broker.
3. Done when the generator publishes to those topics and the counts match.

Status: COMPLETED. `make topics` (and `make topics CHECK=1`) manages the
contract in `scripts/manage_topics.py`; `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`
is set in `compose/core.yml`. Deviations: the declared contract is 3
partitions and replication factor 1 for each source topic, 1 partition for
`dlq`, and unlimited local retention (`retention.ms=-1`,
`retention.bytes=-1`, `cleanup.policy=delete`) because replay preserves
historical `ingest_time` timestamps. The command is idempotent, reconciles
mutable config, and fails on immutable mismatches (partition count or
replication factor).

## Step 2: Define shared schemas in Spark — COMPLETED

1. Create a module in `spark/` with the envelope schema and one payload schema per topic. Mirror the Pydantic models.
2. Add a small parser that returns a parsed row, or a raw string plus an error reason.
3. Write unit tests against generator samples, including the malformed and `new_field` cases.

Status: COMPLETED. Implemented as the `spark/schemas/` package: `schemas.py`
defines the typed Spark envelope/payload schemas for all six topics, and
`parser.py` provides the strict, exception-free parser. Deviations: instead of
returning a raw string plus an error reason, the parser returns typed
`ParseSuccess` (normalised row dict) or `ParseFailure` (unmodified raw input,
reason, message, optional field) dataclasses, and validation reuses the
generator's Pydantic contracts (`generators.contracts.parse_event`) as the
single source of truth. Tests cover generator samples, malformed JSON,
schema-version changes, unexpected (`new_field`), missing and invalid fields,
and cross-field validation.

## Step 3: Bronze ingestion — COMPLETED

1. Build one streaming job, parameterized by topic, that reads Kafka and keeps the raw value, key, topic, partition, offset and Kafka timestamp.
2. Write append-only Delta to `s3a://bronze/<topic>`, with one checkpoint per topic under `s3a://checkpoints/`.
3. Parse the envelope and payload. Send records that fail strict parsing to a DLQ Delta table and the `dlq` topic.
4. Add `make stream-bronze`.
5. Done when row counts in bronze plus the DLQ equal the events produced, duplicates included.

Status: COMPLETED (verified by Step 4). `spark/streaming/bronze.py` (driven by
`run_bronze.py` / `scripts/stream_bronze.sh`) handles all six topics in one
Spark application by default, or a single topic with `TOPIC=...`;
`make stream-bronze` also supports `ONCE=1`, `MAX_OFFSETS_PER_TRIGGER` and
`TRIGGER_INTERVAL`. Deviations and details:

- Checkpoints are one per topic under `s3a://checkpoints/bronze/<topic>` (an
  extra `bronze/` prefix), and the checkpoint directory holds a stream identity
  file used for idempotent Delta transaction IDs.
- Bronze stores only raw `value`/`key` bytes, Kafka metadata
  (`topic`, `partition`, `offset`, `kafka_timestamp`,
  `kafka_timestamp_type`) and `ingested_at`; valid records are not expanded
  into parsed columns. Strict parsing only decides Bronze vs DLQ routing.
- The Delta DLQ is physically one append-only table per source topic at
  `s3a://bronze/_dlq/<topic>` (single-writer Delta constraint), not one shared
  table. DLQ rows add error fields and `parser_version`; Kafka `dlq`
  publication happens only after the Delta DLQ write succeeds and is
  at-least-once.

## Step 4: Verify with the file backfill path — COMPLETED

1. Run `simulate` with the file sink, then `replay-dump` into Kafka.
2. Compare bronze counts and checksums against the dump. This tests replay and offset recovery.
3. Kill the stream mid-run and restart it. Confirm no data loss and that duplicates are the only extra rows.

Status: COMPLETED. Implemented by `make verify-bronze` /
`scripts/verify_bronze_recovery.py` using the deterministic
`generators/scenarios/verify_step4.yaml` fixture. Deviations and details:

- The verifier is non-destructive and refuses to run unless the topic contract
  is valid and the six source topics, Bronze tables and checkpoints are empty;
  reset with `make nuke && make up-core && make topics` before running.
- Malformed/schema-changed noise is disabled in the Step 4 fixture so every
  dump record is replayable; duplicates, late flushes and clock skew remain
  enabled.
- The check applies a hard `SIGKILL` after every topic has committed a partial
  micro-batch, restarts the same checkpoints with `ONCE=1`, and confirms no
  data loss. "Duplicates are the only extra rows" was tightened: the run must
  have no duplicate `(topic, partition, offset)` coordinates and no offset
  gaps; generator duplicates remain distinct rows at distinct offsets.
- Reconciliation compares per-topic counts and a SHA-256 multiset checksum
  over topic, key bytes, raw JSONL value bytes and `ingest_time`, plus empty
  Delta/Kafka DLQs, unchanged checkpoint identity and table schemas, and
  append-only Delta logs (no remove actions). Artifacts live under
  `data/verify/step4/`; shared comparison logic lives in
  `spark/reconciliation.py`.

## Step 5: Silver layer — COMPLETED

1. Deduplicate by `event_id` using deterministic in-batch deduplication and Delta `MERGE`. Set the watermark on `event_time`, sized from the generator's late-data settings.
2. Add validation rules (non-negative values, required fields) and route failures to the DLQ.
3. Write one silver table per topic, partitioned by event date.
4. Test with `--noise` on. Done when silver has zero duplicate `event_id` values.

Status: COMPLETED (2026-12-28). Silver reads Bronze Delta tables per topic with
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

## Step 6: Dimensions into Postgres — COMPLETED

1. Write a script that loads players, devices, game modes and servers from the generator into Postgres. Use a `game` database with an init SQL file.
2. Join silver to the dimensions, for example for region and plan enrichment.
3. Defer Debezium CDC until this works, because a static load comes first.

Status: COMPLETED (2026-12-28). Postgres `game.dims` contains `players`,
`devices`, `game_modes` (composite key `game_id, mode`) and `servers`, created
by `scripts/postgres_dims_schema.sql` and populated by the deterministic
`scripts/load_dims_postgres.py` loader (hidden `PlayerTruth` excluded). The
schema is mounted into the Postgres init directory alongside
`scripts/init_postgres.sql` (which creates the `airflow` database), and the
loader also applies it because existing volumes are not re-initialized.
Deviations from the initial plan:

- The loader refreshes the four tables as an exact mirror in one transaction
  using staging tables plus upsert/delete of missing keys, rather than a
  truncate-and-insert or simple append.
- Added a two-layer Spark JDBC snapshot beyond the initial bullet:
  `scripts/sync_dims.sh` / `spark/batch/sync_dims.py` load the tables into
  append-only `s3a://bronze/dim_*` snapshots and validated current-state
  `s3a://silver/dim_*` tables (PostgreSQL JDBC driver supplied through
  `spark-submit --packages`). Refresh is operator-driven with
  `make load-dims` / `make sync-dims`; Airflow scheduling is not wired yet.
- Enrichment joins are verified at query time (many-to-one, all keys resolve)
  by `make verify-dims`; Silver event rows are not materialized with dimension
  columns, and only the current snapshot is stored (no SCD Type 2 yet).
- Raw Bronze dimensions remain available for the deferred Debezium CDC
  migration (Step 12). See [dimensions.md](dimensions.md).

## Step 7: Gold streaming metrics — COMPLETED

1. One-minute windows for concurrent users, queue-time p95, server health and active matches.
2. Anti-cheat features per player: headshot rate, reaction time, accuracy, `pre_aimed` ratio, and report counts. Combine them into rule-based flags.
3. Write to Delta and to Postgres through `foreachBatch` upserts.

Status: COMPLETED (2026-12-29). Implemented four live Gold Delta tables
(`gold.live_ccu_1m`, `gold.live_matchmaking_1m`, `gold.server_health_1m`,
`gold.anti_cheat_flags`) from Silver Delta with Structured Streaming `update`
mode, one-minute event-time windows, one-hour anti-cheat feature windows,
current-snapshot dimension enrichment, and keyed `foreachBatch` upserts into
both `s3a://gold/<table>` and Postgres `serving.*` (psycopg transactional
upserts). `make stream-gold` / `make verify-gold`; see
[gold-metrics.md](gold-metrics.md). Details and deviations:

- Structured Streaming rejects `countDistinct`; one-minute window distinct
  counts use bounded `size(collect_set(...))` aggregations instead.
- Postgres `serving.anti_cheat_flags` keeps one latest row per player (update
  guarded by `EXCLUDED.window_start >= current.window_start`), while Delta
  retains per-window history for all four tables.
- Anti-cheat baseline thresholds (5 damage events, accuracy 0.45, headshot
  rate 0.30, reaction 350 ms, pre-aim ratio 0.35, 2 reports) are configurable
  via CLI/stream env and remain to be tuned against `PlayerTruth` in Step 10.
  Hidden truth columns are excluded from Gold and serving.
- `make verify-gold` reconciled the deterministic Step 5 fixture: 178 CCU,
  73 matchmaking, 173 server-health and 54 anti-cheat rows (24 flagged players)
  matched Delta, batch recomputation and Postgres; rerun changed no rows or
  stream identities.
- Deferred to later steps: Airflow scheduling/compaction and batch rebuilds
  (Step 9), anti-cheat precision/recall evaluation (Step 10), and Debezium CDC
  (Step 12). Step 8 adds the fifth Gold target `live_revenue_1m` and the
  Grafana dashboard.

## Step 8: Serving and dashboards — COMPLETED

1. Add Grafana to compose, with Postgres as the data source.
2. Build panels for CCU by region, queue p95, server health, revenue, and flagged players.
3. Run the generator at `--speed 1` with `--start now` so the dashboard moves.

Status: COMPLETED (2026-12-30). Grafana is served from `compose/core.yml` on
port 3000 with env-based admin credentials, a provisioned Postgres datasource
(`game-postgres`), and a provisioned 13-panel dashboard
(`grafana/dashboards/game_telemetry.json`) covering CCU, matchmaking, server
health, flagged players, and revenue. Added the fifth Gold/serving target
`live_revenue_1m` from Silver `purchases`, grouped by
`(window_start, region, platform, currency)` with cents columns for purchases,
refunds, gross revenue, refund amount, and net revenue. `make smoke-grafana`
verifies health, datasource connectivity, and dashboard provisioning;
`make verify-gold` and reconciliation now cover all five tables. See
[serving-dashboard.md](serving-dashboard.md) and
[gold-metrics.md](gold-metrics.md). Deviations from the original checklist:
Grafana lives in `core.yml` rather than a separate compose file, and revenue is
a live one-minute table from Silver purchases rather than waiting for Step 9
batch aggregation.

## Step 9: Airflow batch — COMPLETED

1. Replace the smoke DAG with hourly compaction and optimization.
2. Add daily gold rebuilds from silver: retention, ARPU, refund rates and matchmaking quality.
3. Add quality gates and a reconciliation job that compares batch results with streaming estimates.
4. Add a backfill DAG that takes a date range.

Status: COMPLETED (2026-12-30). Replaced `smoke_spark_batch` with three DAGs:
`gold_maintenance_compaction` (`0 * * * *` UTC, Delta `OPTIMIZE` with
configured `ZORDER` + `VACUUM RETAIN 168 HOURS`), `gold_batch_daily`
(`0 2 * * *` UTC), and manual `gold_batch_backfill` (`start_date`/`end_date`
inclusive UTC). Batch PySpark jobs live in `spark/batch/` with batch Gold
schemas in `batch_gold_model.py`: `gold.retention_cohorts`,
`gold.monetization_daily`, `gold.matchmaking_quality_daily`, and
`gold.streaming_batch_reconciliation`. Quality gates validate schemas, keys,
values, completeness, and reconciliation pass/fail; Additive revenue
(counts/gross/refund/net) and matchmaking (`queue_joined`,
`queue_time_samples`) metrics are reconciled against streaming Gold. Commands
and details are in [batch-gold.md](batch-gold.md).

Deviations/details:

- The daily/backfill chain has a fourth task, `verify_reconciliation`, after
  the reconciliation job writes rows, so the reconciliation quality gate can
  fail the DAG; the other three stages are rebuild → batch quality → reconcile.
- The Airflow image mounts `spark/` and `generators/` under `/opt/jobs` with
  `PYTHONPATH=/opt/airflow/dags:/opt/jobs` so driver imports resolve; Spark jobs
  use the existing `SparkSubmitOperator`/MinIO/Delta configuration.
- `scripts/verify_batch.py` accepts optional `--gold-root`/`--silver-root`/
  `--bronze-root` for isolated verification (and defaults to the standard
  `s3a://gold`, `s3a://silver`, `s3a://bronze`). On the deterministic fixture,
  the batch tables hold 1 retention row (77 cohort players, D1/D7/D30 null),
  1 monetization row (44 purchases, 23 refunds, 57,569 gross cents, 29,928
  refund cents, 27,641 net cents), 1 matchmaking row (174 queue joins, 13
  matches found/started, 12 ended, 125 queue-time samples), and 7 passing
  reconciliation rows (0 failed).

## Step 10: Evaluate anti-cheat — COMPLETED

Join flagged players to the hidden `PlayerTruth` table and compute precision and recall by `cheater_type` (`aim` vs `info`). Tune thresholds, and write the results up as an ADR.

Status: COMPLETED (2027-01-01). Implemented host-side evaluation and
deterministic threshold tuning in `spark/anti_cheat_evaluation.py` and
`scripts/evaluate_anti_cheat.py`, with a Spark export job
(`spark/verification/export_anti_cheat_features.py`) that reads only
production feature/flag columns from `gold.anti_cheat_flags`. Hidden
`PlayerTruth` is regenerated from the scenario config in the host process and
never written to storage. `make evaluate-anti-cheat` reports player-level and
window-level precision/recall/confusion metrics by `cheater_type` (`aim`,
`info`, `none`) and exposes `TUNE=1` for the 17,280-candidate deterministic
grid. On the Step 5 fixture the tuned defaults raised player-level `flagged`
precision from `0.474` to `0.692` at `0.600` recall (F1 `0.529` to `0.643`) and
reduced false positives on non-cheaters from 10 to 4. Adopted thresholds:
`min_damage_events=8`, `aim_accuracy=0.45`, `aim_headshot_rate=0.45`,
`info_pre_aim_ratio=0.40`, `min_reports=3`, retaining `reaction_time_ms=350`
(the grid selected 200 only by tie-break because no fixture window met the
reaction rule). Deviations/notes: evaluation scores existing
`gold.anti_cheat_flags` only (no `cheater_features_daily`); hidden truth is not
landed in storage; the small fixture caveat is documented. Full results and
alternatives are in
[ADR 0003](adr/0003-anti-cheat-rule-evaluation-and-thresholds.md). Existing
local Gold rows retain prior flags until rebuilt; verification covered pure
evaluation/tuning/export tests and the local fixture export. See
[step10-anti-cheat-proposal.md](step10-anti-cheat-proposal.md).

## Step 11: Observability

Fill in `observability.yml` with Prometheus and Grafana. Track Kafka consumer lag, stream batch duration and input rate, Airflow SLA misses, and data freshness.

## Step 12: Hardening and chaos

1. Add Schema Registry and Debezium CDC for the dimensions.
2. Move to a 3-broker Kafka with RF=3 and `min.insync.replicas=2`. Add TLS or SASL and PII handling.
3. Run the failure experiments: broker and worker kills, a late-data flood, schema-breaking changes, hot-key skew and a load spike.
4. Write each result as an ADR, then finish the README for interviews.

## Milestones

| Milestone | Steps | Outcome | Status |
| --- | --- | --- | --- |
| A | 1 to 4 | Recoverable bronze layer | COMPLETED |
| B | 5 to 8 | End-to-end live dashboard | COMPLETED |
| C | 9 to 10 | Batch and an evaluated anti-cheat rules engine | COMPLETED |
| D | 11 to 12 | Production-style story | PENDING |