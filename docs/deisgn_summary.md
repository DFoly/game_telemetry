# Design Summary — Game Telemetry Platform

## 1. Purpose & Status

Local Docker-based live-ops telemetry and anti-cheat data platform (interview-prep project).
Target pipeline: **Python synthetic generator → Kafka (KRaft) → PySpark Structured Streaming → Delta Lake on MinIO (bronze/silver/gold) → Postgres/Grafana**, with **Airflow + PySpark batch** rebuilds, Debezium CDC for dimensions, Prometheus observability, Schema Registry (all later phases).

### Built so far

- **Infrastructure (`compose/core.yml`)**: Kafka 3.9.0 single-broker KRaft (external `localhost:9094`, internal `kafka:9092`); MinIO (ports 9000/9001); Postgres 17 (port 5433, `wal_level=logical`, only `airflow` DB created so far); Spark 4.1.4 master/worker (`spark://spark-master:7077`) with Delta 4.3.0, Kafka connector, S3A jars via Ivy. Smoke jobs for Kafka, MinIO, Postgres, Spark, Airflow exist.
- **Airflow 3.4.1** (`compose/airflow.yml`) with LocalExecutor and Step 9 DAGs for hourly Delta maintenance, daily batch Gold/quality/reconciliation, and manual date-range backfill (`airflow/dags/`).
- **Generator (`generators/`)**: complete synthetic simulator (v0+) with deterministic dims, sessions, matchmaking, server metrics/incidents, gameplay, hidden cheaters, purchases/refunds, reports, delivery noise, file/Kafka sinks, backfill validation and replay, and tests. See `generators/README.md` for details.
- **`docs/architecture-overview.md`**: full target architecture diagram and component status.
- **Not built yet**: real Spark streaming ingestion jobs (only a deliberately minimal `spark/streaming/smoke_stream.py` Kafka→Delta smoke test), schema registry, Debezium, serving store sync, dashboards, observability stack (observability compose file is empty).

> Note: the working tree has uncommitted changes adding backfill/replay CLI, smoke validation, and related generator tests.

## 2. Target Architecture (High Level)

```
Generator (Python) ──JSON events──► Kafka topics (6 event families)
Postgres dimensions ─Debezium CDC (planned)─► Kafka
Kafka ─► Spark Structured Streaming ─► Bronze (raw Delta) ─► Silver (dedup, validate, watermarks) ─► Gold (1-min live metrics)
                                         └─ malformed rows ─► DLQ topic
Airflow ─► PySpark batch ─► hourly/daily Gold rebuilds (retention, ARPU, matchmaking quality, reconciliation, SCD2 profiles)
Gold ─► Postgres serving store ─► Grafana; Prometheus for Kafka lag / Spark / Airflow SLAs
```

- **MinIO buckets**: `bronze`, `silver`, `gold`, `checkpoints`. All lake tables Delta.
- **Streaming contract**: Bronze keeps raw event fields (`event_id`, `event_time`, `ingest_time`, `schema_version`); Silver dedups by `event_id`, applies watermarks for late console/mobile events and schema validation, routes bad rows to DLQ; Gold emits 1-minute CCU, queue-time p95, server health and anti-cheat flags.
- **Batch**: hourly/daily recomputation and reconciliation against streaming estimates.
- **Dimensions**: players/devices/servers/modes currently generated in Python only; not yet loaded into Postgres (planned CDC source).
- **Serving**: Postgres (planned) backed Grafana dashboards.

## 3. Data Model

### Event envelope (every Kafka message value, JSON)

All timestamps are timezone-aware ISO-8601 UTC. Wire format is Pydantic `model_dump_json()` of:

| Field | Type | Notes |
|---|---|---|
| `event_id` | string | UUIDv5, deterministic from `producer_id`, topic and a natural key; retries/duplicates reuse it |
| `event_type` | string | See per-topic values below |
| `event_time` | timestamp | When the event occurred (UTC) |
| `ingest_time` | timestamp | When it entered the pipeline (UTC); includes simulated delivery delay/late flush/clock skew; also used as the Kafka record timestamp |
| `schema_version` | int | Currently `1` (scenario-configured) |
| `producer_id` | string | e.g. `sim-local`, `sim-smoke` |
| `payload` | object | Topic/event-specific fields below (nested inside `payload`) |

Payload models use `extra="forbid"`, so unexpected fields (used by schema-change noise) are rejected by strict parsers.

### Topics, event types, Kafka keys, payloads

Kafka **key** = partition key; **Kafka timestamp** = `ingest_time`; value = UTF-8 JSON envelope.
Keys: `player_id` for session/match/gameplay/purchase events; `reporter_id` for reports; `server_id` for server metrics.

#### `session_events` (key: `player_id`)
Common fields: `player_id`, `session_id`, `device_id`, `platform`, `client_version`, `ip_region`.

| `event_type` | Additional payload fields |
|---|---|
| `login` | — |
| `heartbeat` | `heartbeat_seq` (int ≥1) |
| `logout` | `reason` (str), `session_duration_ms` (int ≥0) |

#### `match_events` (key: `player_id`)
Common fields: `player_id`, `session_id`, `game_id`, `mode`, `region`, `ranked` (bool).

| `event_type` | Additional payload fields |
|---|---|
| `queue_joined` | `queue_ticket_id` |
| `match_found` | `queue_ticket_id`, `match_id`, `queue_time_ms` (≥0), `server_id` |
| `match_started` | `match_id`, `team_id`, `server_id` |
| `match_ended` | `match_id`, `team_id`, `server_id`, `duration_ms` (≥0), `won` (bool) |

#### `gameplay_events` (key: `player_id`)
Common fields: `player_id`, `session_id`, `match_id`, `team_id`, `game_id`, `mode`, `region`, `server_id`.

| `event_type` | Additional payload fields |
|---|---|
| `damage` | `engagement_id`, `target_id`, `weapon`, `headshot` (bool), `reaction_time_ms`, `pre_aimed` (bool), `damage`, `shots_fired`, `shots_hit` |
| `kill` | `engagement_id`, `victim_id`, `weapon`, `headshot`, `reaction_time_ms`, `pre_aimed`, `shots_fired`, `shots_hit` |
| `death` | `engagement_id`, `killer_id`, `weapon`, `headshot` |
| `score` | `points`, `reason`, `score_after` |
| `item_use` | `item`, `quantity` |

No positions/coordinates or movement events exist by design.

#### `purchases` (key: `player_id`)
Common fields: `player_id`, `session_id`, `transaction_id`, `sku`, `product_type`, `quantity`, `amount_cents`, `currency` (3-letter), `region`, `platform`.

| `event_type` | Additional payload fields |
|---|---|
| `purchase` | `payment_method` |
| `refund` | `reason` (same `transaction_id` as original purchase) |

#### `reports` (key: `reporter_id`)

| `event_type` | Payload fields |
|---|---|
| `player_report` | `reporter_id`, `target_id`, `match_id`, `game_id`, `mode`, `region`, `reason`, `source` |

#### `server_metrics` (key: `server_id`)

| `event_type` | Payload fields |
|---|---|
| `snapshot` | `server_id`, `region`, `player_count`, `capacity`, `active_matches`, `cpu_pct`, `tick_rate_hz`, `ping_ms`, `packet_loss_pct`, `degraded` (bool) |

### Dimensions & hidden truth (generated in Python, not yet in Postgres, never in events)

- `Player`: `player_id` (`p_000001`…), `region`, `country`, `platform`, `account_created_at`, `birth_year_bucket`, `email_hash` (synthetic SHA-256), `plan` (`free`/`plus`).
- `Device`: `device_id` (`<player_id>-d1`/`-d2`), `player_id`, `platform`, `operating_system`, `client_version`.
- `GameMode`: `game_id`, `mode`, `max_team_size`, `ranked`.
- `Server`: `server_id` (`<region>-srv-001`…), `region`, `capacity`.
- `PlayerTruth` (hidden ground truth, never serialized): `player_id`, `true_skill`, `activity_tier` (casual/regular/core/whale), `lifetime_days`, `cheater_type` (`none`/`aim`/`info`), `cheat_intensity`. Useful for evaluating anti-cheat rules offline.

### Semantics & delivery noise (important for ingestion design)

- **Late data**: `ingest_time` can lag `event_time` by up to minutes (late flush; demo up to 3600s at 1%); clock skew perturbs ingest delay by up to ±2s (1%), clamped so `ingest_time >= event_time` always holds. `event_time` is the event-time watermark column.
- **Duplicates**: at-least-once duplicates have identical `event_id`, key, wire value, and Kafka timestamp, emitted again after a delay. Silver must dedup by `event_id`.
- **Malformed JSON**: low-probability truncated JSON records with an incomplete payload (demo 0.02%).
- **Schema-changed**: low-probability record with `schema_version + 1` and an unexpected `payload.new_field = "unexpected"`; strict parsing fails and should route to DLQ / be handled.
- **Deterministic IDs**: natural keys include `<session_id>:heartbeat:<seq>`, `<match_id>:<player_id>:match_found`, `<server_id>:<timestamp>` etc.; re-running same seed/scenario is byte-identical.
- **Warm-up**: events before `start_time` are simulated for state but not published; events clipped at run end.
- **Demo scenario** (`generators/scenarios/demo.yaml`): seed 42, `producer_id: sim-local`, start `2026-01-09T00:00:00Z`, 48h, ~28k existing players + 120 signups/day, 4 regions, 4 platforms, 3 modes, 1 server incident, purchases/reports/gameplay/cheaters enabled, low-rate delivery noise enabled.
- **File dump layout** (bronze-like backfill path): `output_dir/topic=<topic>/dt=YYYY-MM-DD/part-<run_id>.jsonl`, partition date = UTC `event_time` date, one JSON envelope per line. `validate-dump` and `replay-dump` exist; replay sends parseable records with original key and `ingest_time` timestamp, skipping corrupt lines.

## 4. Practical Notes for Building Spark Streaming Ingestion

- Generator CLI: `uv run python -m generators simulate --sink kafka --bootstrap-servers localhost:9094 --speed 0` (or `--speed 1`, `--start now`); `smoke-kafka [--noise]`. Use `uv`, not pip.
- `spark/streaming/smoke_stream.py` is only a smoke skeleton—it reads a flat test schema, **not** the real nested envelope; real ingestion should parse the envelope + `payload` with per-topic schemas, preserve `event_id`/`event_time`/`ingest_time`/`schema_version`, add `ingest_time` processing metadata as needed, and use `event_id` for dedup.
- Topics are plain JSON, no Schema Registry yet; Kafka broker is single-node with default partitions for auto-created topics (smoke test creates temporary topics with 3 partitions).
- Existing Delta smoke paths: `s3a://bronze/...`, `s3a://silver/...`, checkpoints under `s3a://checkpoints/...`; S3A conf uses `http://minio:9000`, path-style access, SSL disabled.
- Postgres (`postgres:5432` internal / `localhost:5433` external) currently has no dimension tables besides `airflow` database; dimensions would need seeding from generator output before CDC.
