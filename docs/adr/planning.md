# Live-Ops Telemetry & Anti-Cheat Data Platform

A local, Docker-based data engineering project for staff-level interview prep. It covers streaming and batch processing, orchestration, pub/sub, and the reliability, availability, consistency and security concepts from *Fundamentals of Data Engineering* and *Designing Data-Intensive Applications*.

## 1. Goals

- Practice tools not used before: Kafka (KRaft), PySpark Structured Streaming, Airflow, MinIO, Delta Lake, Schema Registry, Debezium.
- Build interview stories around trade-offs, failure modes and design decisions, backed by ADRs.
- Cover both real-time metrics and daily/hourly batch reconciliation from one data source.
- Relevant to gaming (PlayStation, studios) and to finance-style concerns (fraud, reconciliation, auditability).

## 2. Use Case

Live-ops telemetry and anti-cheat for a multiplayer game.

**Real-time layer (Spark Structured Streaming)**
- Concurrent users, matches in progress, queue-time percentiles by region and mode (1-minute windows).
- Server health: p95 latency, tick rate, packet loss.
- Anti-cheat flags: rolling per-player accuracy and headshot z-scores, impossible-movement checks (stateful sliding windows).
- Dead-letter queue for malformed events, watermarks for late console/mobile events.

**Batch layer (Airflow + PySpark)**
- Daily/hourly: retention cohorts, session length, engagement, matchmaking quality.
- Reconciliation: rebuild gold tables from bronze and compare to streaming estimates (measure drift from late data).
- Player profile as SCD Type 2, cheater-detection feature table.
- Compaction, data-quality gates, backfills, replay from raw logs.

**Serving:** Live Grafana/Superset dashboard (CCU, queue times, server health, flagged-player feed) backed by ClickHouse or Postgres.

## 3. Architecture
Generator (Python) --> Kafka (KRaft) --> Spark Structured Streaming --> Delta on MinIO (bronze/silver/gold)
Postgres (dims) --Debezium CDC--> Kafka |
Airflow --> PySpark batch jobs --> gold tables
Spark Streaming --> Serving store (ClickHouse/Postgres) --> Grafana/Superset
Prometheus + Grafana: Kafka lag, Spark batch time, Airflow SLAs


| Layer | Tool |
|---|---|
| Ingestion / pub-sub | Kafka (KRaft), Schema Registry (Avro/Protobuf) |
| CDC | Debezium on Postgres |
| Streaming | PySpark Structured Streaming |
| Batch | PySpark |
| Orchestration | Airflow |
| Storage | MinIO (S3-compatible) + Delta Lake |
| Serving | ClickHouse or Postgres, Grafana/Superset |
| Observability | Prometheus, Grafana |
| Packaging | Docker Compose (split core / airflow / observability), uv |

**Version note:** Pin versions. Spark 4.3 is newest, but Delta/Iceberg builds lag. Use Spark 4.0.x or 4.1.x with a compatible Delta release.

## 4. Synthetic Data

### Difficulty
Moderate. Schemas and emission are easy. Realism (cycles, skew, correlation, messy delivery) is the hard part. Build a clock-driven simulator, not independent random rows. Run at 1x for live streaming or accelerated (e.g. 1000x) to backfill history for batch.

### Reference / dimension data (Postgres, CDC later)
- `players`: player_id, region, country, platform, account_created_at, birth_year_bucket, email_hash, plan
- `devices`: device_id, player_id, platform, OS, client_version
- `games` / `modes`: game_id, mode, max_team_size, ranked_flag
- `servers`: server_id, region, capacity

### Event topics (Kafka)
| Topic | Events | Key fields |
|---|---|---|
| `session_events` | login, logout, heartbeat | player_id, session_id, device_id, client_version, ip_region |
| `match_events` | queue_joined, match_found, match_started, match_ended | match_id, player_ids, queue_time_ms, mode, server_id |
| `gameplay_events` | kill, death, damage, score, item_use | match_id, player_id, ts, coordinates, weapon, accuracy |
| `server_metrics` | tick latency, CPU, player count | server_id, ping_ms, tick_rate, packet_loss |
| `purchases` (optional) | purchase, refund | player_id, sku, amount, currency |
| `reports` | player reports | reporter_id, target_id, reason |

All events carry: `event_id` (deterministic), `event_time`, `ingest_time`, `schema_version`, `producer_id`.

### Realism checklist
- **Time patterns:** evening peaks, weekend lift, regional time zones, spikes for patches/events.
- **Player skew:** heavy-tailed play time (Zipf/log-normal/Pareto), high new-player churn.
- **Skill model:** latent skill rating drives outcomes, kill rate, accuracy (plus noise).
- **Matchmaking:** queue time grows with small pools (off-peak, high skill, small regions).
- **Retention:** churn model giving realistic D1/D7/D30 decay.
- **Cheaters (~0.5-2%):** labeled in a hidden ground-truth table; anomalous accuracy, headshot rate, reaction time, impossible movement. Use labels to evaluate detection rules.
- **Incidents:** server degradation raises latency and queue times.
- **Delivery noise:** offline buffering with late flush, at-least-once duplicates, clock skew, rare malformed/schema-changed events.
- **Hot keys:** popular mode/region on launch day.

### Generator design
- Python + NumPy, seeded RNG for reproducibility.
- Files in `generators/`: `config`, `entities.py`, `behavior.py`, `noise.py`, `producer.py`.
- Modes: real-time (1x), accelerated backfill, file dump for batch tests.
- Validate output: hourly CCU curve, retention decay, cheater separation.

## 5. Concepts Practiced

| Concept | Experiment |
|---|---|
| Reliability | Kill broker / Spark worker, verify checkpoint recovery; DLQ for bad payloads |
| Availability | 3 brokers, RF=3, `min.insync.replicas=2`; observe durability vs availability |
| Consistency | Eventually consistent dashboard; deterministic event IDs + Delta `MERGE`; reconcile vs daily batch |
| Scalability | Partition by `player_id`/`match_id`; simulate hot key; salting, consumer-group scaling |
| Security | TLS/SASL on Kafka; hash/tokenize PII (email, IP); masked analyst views; RBAC |
| DataOps | Quality gates (Great Expectations/Soda), lineage, ADRs, monitoring |
| Schema evolution | Backward/forward compatible changes via Schema Registry |

## 6. Repo Layout
game-telemetry/
compose/ core.yml, airflow.yml, observability.yml
generators/ config, entities.py, behavior.py, noise.py, producer.py
spark/ Dockerfile, streaming/, batch/
airflow/ dags/, plugins/
schemas/ Avro/Protobuf contracts
docs/adr/ decision records
scripts/ smoke tests
Makefile up-core, down, smoke-*
pyproject.toml uv.lock .python-version


**Conventions**
- uv for host Python (`uv sync`, `uv run`); never `pip install` into base Python.
- Each container image installs its own locked deps (`uv sync --locked`); do not mount the host `.venv`.
- Pin all image tags.

## 7. Build Plan

### Phase 0: Backbone (each with a smoke test)
1. Kafka (single broker, KRaft, dual listeners) - **built**
2. MinIO + buckets (`bronze`, `silver`, `gold`, `checkpoints`) + boto3 smoke test
3. Postgres
4. Spark image (Kafka connector, Delta, S3A jars) + streaming smoke test: Kafka -> Delta on MinIO
5. Airflow triggering a Spark batch job

Steps 2 and 3 are independent. Step 4 needs 1 and 2. Step 5 needs 3 and 4.

### Phase 1: Streaming
- Generator v0: entities + session and match events.
- Spark job with event-time windows, watermarks, dedup, DLQ.

### Phase 2: Batch and serving
- Airflow DAGs: compaction, daily gold rebuilds, quality gates, backfills.
- Serving store + live dashboard.

### Phase 3: Hardening
- 3-broker Kafka, Schema Registry, Debezium CDC, TLS/SASL, PII hashing.

### Phase 4: Chaos and writeup
- Broker/worker kills, duplicate injection, schema breaks, 10x spike, hot-key skew.
- Document results as ADRs; write system-design README for interview walkthroughs.

### Generator milestones
1. v0: entities, session and match events (end-to-end test).
2. Gameplay events + skill model.
3. Cheaters, incidents, delivery noise.

## 8. Constraints

- Databricks Free Edition is serverless-only with restricted outbound network access, so it is not used as the main platform. Optionally use it later for gold-layer batch tables and governance exercises.
- Everything runs locally in Docker.

## 9. Open Decisions

- Delta Lake vs Iceberg (default: Delta).
- Serving store: ClickHouse vs Postgres.
- Dashboard: Grafana vs Superset.
- Whether to build the generator before the remaining infrastructure steps.