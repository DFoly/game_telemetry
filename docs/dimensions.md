# Dimensions: Postgres source and Delta snapshots

Step 6 adds the reference/dimension data path while keeping Postgres separate
from the analytical Silver event tables.

- **Postgres (`game.dims`)** is the operational source for players, devices,
  game modes and servers.
- **MinIO Delta** is the analytical copy: raw append-only snapshots at
  `s3a://bronze/dim_*` and typed current-state tables at `s3a://silver/dim_*`.
- **Silver events remain normalized.** Analysts and Gold jobs join dimension
  tables at query time (for example player region/plan or server
  region/capacity) instead of copying mutable attributes into every event row.
- **Hidden `PlayerTruth` is excluded.** `true_skill`, `activity_tier`,
  `lifetime_days`, `cheater_type` and `cheat_intensity` are never written to
  Postgres or Delta.

Debezium CDC remains deferred to Step 12. The static JDBC snapshot can later be
replaced by CDC while keeping the same `dim_*` table names and columns.

## Postgres schema

The idempotent schema lives in `scripts/postgres_dims_schema.sql` and is
mounted into the Postgres init directory so a fresh stack creates an empty
`dims` schema. The loader also applies the same DDL because existing Postgres
volumes are not re-initialized.

| Table | Columns and key |
| --- | --- |
| `dims.players` | `player_id` PK, `region`, `country`, `platform`, `account_created_at`, `birth_year_bucket`, `email_hash`, `plan` |
| `dims.devices` | `device_id` PK, `player_id` FK -> `dims.players`, `platform`, `operating_system`, `client_version` |
| `dims.game_modes` | `game_id`, `mode`, `max_team_size`, `ranked`; composite PK `(game_id, mode)` |
| `dims.servers` | `server_id` PK, `region`, `capacity` |

`game_modes` uses `(game_id, mode)` because a game such as `arena` can have
multiple modes (`casual_5v5`, `ranked_5v5`, `duo_2v2`). Event joins use both
columns.

## Load into Postgres

`scripts/load_dims_postgres.py` loads the selected scenario with
`generators.dims.generate_dimensions`, keeps only public fields, and refreshes
all four tables in one transaction using staging tables plus upsert/delete of
missing keys. Reruns converge to the exact generated scenario state.

```bash
make load-dims                                  # demo.yaml
make load-dims CONFIG=generators/scenarios/verify_step5.yaml
```

The loader uses `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_USER`,
`POSTGRES_PASSWORD`, and `POSTGRES_DB`, with the same local defaults as
`scripts/smoke_postgres.py` (`localhost:5433`, `postgres`, `game`).

## Snapshot to Delta

`spark/batch/sync_dims.py` (run through `scripts/sync_dims.sh`) reads
`dims.players`, `dims.devices`, `dims.game_modes` and `dims.servers` over JDBC
from the Spark container and writes:

| Layer | Location | Semantics |
| --- | --- | --- |
| Bronze raw snapshot | `s3a://bronze/dim_<table>` | Append-only snapshot rows plus `snapshot_id`, `loaded_at`, `source_table`; retries with the same snapshot ID are idempotent |
| Silver current dimension | `s3a://silver/dim_<table>` | Current row per primary key plus `snapshot_id`, `loaded_at`; overwritten only after all four raw snapshots validate and are durable |

The Spark job validates primary-key nullability/uniqueness and the
`devices.player_id -> players.player_id` relationship before replacing Silver
tables. JDBC reads use `org.postgresql:postgresql:42.7.4` through
`spark-submit --packages`.

```bash
make sync-dims
```

## Operational cadence

Step 6 keeps the dimension refresh operator-driven: `make load-dims` seeds
Postgres from a scenario, and `make sync-dims` snapshots it into Delta. Airflow
and Debezium are not wired into this path yet. In the finished platform,
Postgres remains the operational source of truth and Debezium streams changes
through Kafka; Airflow schedules Gold/reconciliation batch work and periodic
fallback snapshots rather than serving as the normal writer of dimension rows.
The generator loader is therefore the demo stand-in for game backend/admin
writes until CDC arrives.

## Enrichment joins

Dimensions are joined at query/Gold time. Examples:

```sql
SELECT p.event_id, p.player_id, pl.region, pl.plan
FROM silver.purchases p
LEFT JOIN players pl ON pl.player_id = p.player_id;

SELECT m.event_id, m.player_id, pl.region AS player_region,
       s.region AS server_region, s.capacity, gm.max_team_size
FROM silver.match_events m
LEFT JOIN players pl ON pl.player_id = m.player_id
LEFT JOIN servers s ON s.server_id = m.server_id
LEFT JOIN game_modes gm ON gm.game_id = m.game_id AND gm.mode = m.mode;

SELECT sm.event_id, sm.server_id, s.region, s.capacity
FROM silver.server_metrics sm
LEFT JOIN servers s ON s.server_id = sm.server_id;

SELECT se.event_id, se.device_id, d.operating_system, d.client_version
FROM silver.session_events se
LEFT JOIN devices d ON d.device_id = se.device_id;
```

Table names in these SQL examples assume the Delta paths are registered in a
catalog or temp view; physically they are the Delta directories above. Step 6
stores the current snapshot, so historical point-in-time joins require SCD
Type 2 later. The verification job checks these joins are many-to-one and that
all event keys resolve (`purchases`, `session_events`, `match_events`,
`gameplay_events`, `reports`, and `server_metrics`), including
`session_events.device_id -> devices.device_id`.

## Verification

```bash
make verify-dims
# or against another scenario:
make verify-dims CONFIG=generators/scenarios/demo.yaml
```

The verifier requires the core containers including Postgres. It uses the
deterministic `generators/scenarios/verify_step5.yaml` fixture by default so
the dimensions match the Step 5 Silver data. It:

1. loads Postgres and checks columns/rows exactly match the generated scenario;
2. snapshots into Bronze/Silver and compares counts, key sets/checksums,
   schemas, null/duplicate keys and current snapshot metadata;
3. checks Silver-to-dimension enrichment joins where Silver event tables exist,
   ensuring row counts do not multiply and keys resolve;
4. injects a stale Postgres server row, reruns load and sync, and verifies the
   stale row is deleted, Silver stays stable, and raw Bronze gains exactly one
   new snapshot per run.

Logs for each load, sync and reconciliation step are written under
`data/verify/step6/`.

## Observed verification

A run on 2026-12-28 against a clean dimension Delta state using
`make verify-dims` (default `generators/scenarios/verify_step5.yaml`) passed
all checks:

| Dimension | Postgres rows | Silver rows | Bronze rows per snapshot | Bronze total after rerun | Silver key checksum prefix |
| --- | ---: | ---: | ---: | ---: | --- |
| `players` | 80 | 80 | 80 | 160 | `af6a3b07309e` |
| `devices` | 80 | 80 | 80 | 160 | `4c7a15e201d9` |
| `game_modes` | 1 | 1 | 1 | 2 | `b02d66f305ce` |
| `servers` | 1 | 1 | 1 | 2 | `cf3d4fb1a249` |

Total: **162 dimension rows** matched across Postgres, Bronze snapshots and
Silver current tables, with zero null/duplicate primary keys, typed schemas,
and no hidden `PlayerTruth` columns. The stale Postgres server row injected
before the rerun was deleted by the exact-mirror refresh, and Silver counts and
key checksums were unchanged after the second snapshot.

The enrichment checks resolved every Silver event key and preserved row
counts:

| Silver events | Rows | Enriched rows | Unmatched |
| --- | ---: | ---: | ---: |
| `session_events` (player + device) | 2,067 | 2,067 | 0 |
| `match_events` (player + server + game mode) | 536 | 536 | 0 |
| `gameplay_events` (player) | 1,327 | 1,327 | 0 |
| `purchases` (player) | 67 | 67 | 0 |
| `reports` (reporter) | 78 | 78 | 0 |
| `server_metrics` (server) | 173 | 173 | 0 |

The same run's full unit suite passed (`118 passed`). Logs from the final run
are under `data/verify/step6/` (ignored by Git).
