# System overview (review draft)

A one-page map of the platform: live streaming, batch rebuilds, dimensions,
serving and observability. Serving uses **Postgres** and dashboards use
**Grafana**. The diagram uses one colour (ink on white) so it reads like the
reference sketch.

## Detailed view

![System architecture overview](architecture-overview.png)

Hand-drawn render: `architecture-overview.png` (vector source:
`architecture-overview.svg`, generated locally with rough.js). Solid arrows are
built paths; dashed arrows are planned.

### Editable Mermaid source

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#ffffff', 'primaryTextColor': '#000000', 'primaryBorderColor': '#000000', 'lineColor': '#000000', 'secondaryColor': '#ffffff', 'tertiaryColor': '#ffffff', 'clusterBkg': '#ffffff', 'clusterBorder': '#000000', 'fontFamily': 'sans-serif'}}}%%
flowchart LR
    subgraph GEN["Generator (Python synthetic telemetry)"]
        GEN1["session, match, gameplay, server-metric,<br/>purchase and report events<br/>1x live or accelerated backfill"]
    end

    subgraph DIMS["Reference data"]
        PG["Postgres<br/>players · devices · modes · servers"]
    end

    subgraph BUS["Kafka (KRaft)"]
        K1["event topics: session_events, match_events,<br/>gameplay_events, server_metrics, purchases, reports"]
        K2["DLQ topic: malformed events"]
    end

    subgraph LAKE["PySpark Structured Streaming · Delta Lake on MinIO"]
        direction TB
        BRONZE["Bronze Layer<br/>raw Delta tables per event family<br/>event_id · event_time · ingest_time · schema_version"]
        SILVER["Silver Layer<br/>dedup by event_id · watermarks and late events<br/>schema validation · simple transforms · DLQ routing"]
        GOLD["Gold Layer<br/>1-min live metrics: CCU · queue-time p95<br/>server health · live revenue · anti-cheat flags"]
        BRONZE --> SILVER --> GOLD
    end

    subgraph BATCHBOX["Batch"]
        AF["Airflow<br/>schedules · quality gates · backfills"]
        BATCH["PySpark batch<br/>hourly/daily gold rebuilds: retention cohorts, ARPDAU, ARPPU,<br/>matchmaking quality, reconciliation vs streaming, SCD2 player profile"]
        AF --> BATCH
    end

    SERVE["Postgres<br/>serving store"]
    GRAF["Grafana<br/>live ops dashboard"]
    PROM["Prometheus<br/>Kafka lag · Spark batch time · Airflow SLAs"]

    GEN1 -->|produce| K1
    PG -.->|Debezium CDC| K1
    K1 --> BRONZE
    SILVER -.->|bad rows| K2
    BATCH -->|rebuild gold| GOLD
    BATCH -.->|read bronze / silver| BRONZE
    GOLD --> SERVE --> GRAF
    PROM -.-> GRAF

    classDef ink fill:#ffffff,stroke:#000000,color:#000000
    class GEN1,PG,K1,K2,BRONZE,SILVER,GOLD,AF,BATCH,SERVE,GRAF,PROM ink
```

Notes:

- **Storage:** MinIO holds the `bronze`, `silver`, `gold` and `checkpoints`
  buckets; all lake tables are Delta.
- **Streaming path:** Generator → Kafka → Spark Structured Streaming writes
  Bronze, then Silver, then live Gold (`live_ccu_1m`, `live_matchmaking_1m`,
  `server_health_1m`, `anti_cheat_flags`, `live_revenue_1m`), with watermarks
  for late console/mobile events and a dead-letter topic for malformed rows.
- **Batch path:** Airflow runs hourly Delta `OPTIMIZE`/`VACUUM` maintenance,
  daily PySpark rebuilds of `gold.retention_cohorts`,
  `gold.monetization_daily`, and `gold.matchmaking_quality_daily` from Silver,
  quality gates, and streaming-vs-batch reconciliation
  (`gold.streaming_batch_reconciliation`). A manual DAG backfills an inclusive
  UTC date range; see [batch-gold.md](batch-gold.md).
- **Anti-cheat evaluation:** Step 10 scores `gold.anti_cheat_flags` against
  hidden `PlayerTruth` offline; the Spark job exports only production
  feature/flag rows and hidden truth stays in the host evaluator. Tuned rule
  thresholds and precision/recall results are recorded in
  [ADR 0003](adr/0003-anti-cheat-rule-evaluation-and-thresholds.md).
- **Dimensions:** Postgres `game.dims` holds players, devices, game modes and
  servers; Step 6 snapshots them into `s3a://bronze/dim_*` and
  `s3a://silver/dim_*` over JDBC. Debezium CDC streaming into Kafka is planned
  for a later step.
- **Serving:** Gold `foreachBatch` writes upsert into a Postgres `serving`
  schema (`serving.live_ccu_1m`, `serving.live_matchmaking_1m`,
  `serving.server_health_1m`, latest-per-player `serving.anti_cheat_flags`,
  and `serving.live_revenue_1m`), which backs the provisioned Grafana dashboard
  in `compose/core.yml`.
- **Observability:** Prometheus feeds Grafana with Kafka lag, Spark batch time
  and Airflow SLA metrics.

## Component status

| Component | Role | Status |
|---|---|---|
| Generator | Emits session events; match/gameplay/etc. later | Built (v0) |
| Kafka (KRaft) | Event bus, one broker for now | Built |
| MinIO + Delta Lake | Lakehouse storage, checkpoint location | Built (smoke test) |
| Spark (streaming) | Kafka → Bronze raw Delta + DLQ; Bronze → typed deduplicated Silver Delta + watermark quarantine; Silver → live Gold metrics, revenue, and anti-cheat flags | Implemented (Steps 3–5, 7–8) |
| Spark (batch) | Dimension snapshot sync; daily batch Gold rebuilds, quality gates, streaming reconciliation, and Delta maintenance; offline anti-cheat feature export/evaluation | Implemented (Steps 6, 9, 10) |
| Airflow | Schedules hourly maintenance, daily batch Gold, and manual date-range backfill; no smoke DAG | Implemented (Step 9) |
| Postgres | Dimension source (`game.dims`); live serving store (`serving.*`) | Running; deterministic dimensions (Step 6) and live Gold serving upserts implemented (Steps 7–8) |
| Grafana | Live ops dashboard | Implemented in `compose/core.yml` with provisioned Postgres datasource and dashboard (Step 8) |
| Prometheus | Kafka lag, Spark, Airflow metrics | Planned |
| Debezium CDC | Postgres dimensions → Kafka | Planned |
| Schema Registry | Avro/Protobuf contracts and evolution | Planned |

## How this maps to the reference image

| Reference box | Our version |
|---|---|
| Client Data Stream | Python generator (1x live, accelerated backfill) |
| Kafka Message Queue | Kafka KRaft topics + DLQ, fed by Debezium CDC for dimensions |
| PySpark box | Spark Structured Streaming + Airflow-triggered PySpark batch |
| Bronze Layer | Raw Delta tables per event family |
| Silver Layer | Dedup, schema checks, late events, watermarks, simple transforms |
| Gold Layer | 1-min CCU, queue-time p95, server health, live revenue, anti-cheat flags; daily/hourly batch rebuilds |
| Real Time Dashboard | Provisioned Grafana dashboard on Postgres; Prometheus metrics planned for Step 11 |
