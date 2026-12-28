# Step 6 Proposal: Postgres Dimensions and Delta Dimension Snapshots

Status: **Accepted (2026-12-28)**  
Date: 2026-12-28

## 1. Purpose

Add reference/dimension data to the platform while keeping the operational and
analytical roles separate.

- **Postgres (`game` database)** is the operational source for mutable
  dimension data: players, devices, game modes and servers.
- **MinIO Delta lakehouse** is the analytical copy. Dimension snapshots are
  copied from Postgres into Delta so Silver/Gold jobs and analysts query one
  analytical system, not production Postgres.
- **Debezium CDC is deferred.** Step 6 implements a deterministic static load
  and snapshot copy first. CDC can replace the copy mechanism later without
  changing the downstream Delta tables or enrichment SQL.

Target data flow:

```text
generator scenario config
        |
        v
generate_dimensions() --> Postgres game.dims (players, devices, game_modes, servers)
                                  |
                                  | Spark JDBC full snapshot (Step 6)
                                  v
                        raw Delta snapshot: s3a://bronze/dim_*
                                  |
                                  | typed, validated current snapshot
                                  v
                        Delta dimension tables: s3a://silver/dim_*
                                  |
                                  v
              joined to Silver event facts at query/Gold time
```

Hidden `PlayerTruth` data is intentionally **not** loaded into production
Postgres tables or analyst-facing Delta tables. It remains separate for the
later anti-cheat evaluation step.

## 2. Goals and non-goals

Goals:

1. Create idempotent Postgres DDL for the four dimension tables in a `dims`
   schema inside the existing `game` database.
2. Add a deterministic loader that populates Postgres from
   `generators.dims.generate_dimensions` for a chosen scenario.
3. Copy the Postgres dimension tables into Delta with Spark JDBC, preserving a
   raw snapshot and exposing typed dimension tables for analysis.
4. Demonstrate and verify joining Silver events to dimensions (for example,
   player region/plan enrichment and server region/capacity enrichment).
5. Provide Make targets and automated tests so the flow can be rerun safely.

Non-goals for Step 6:

- Debezium CDC, Kafka dimension topics and real-time replication. These remain
  in Step 12.
- Historical SCD Type 2 tracking or point-in-time plan/region joins. Step 6
  stores the current dimension snapshot; SCD history can be added with CDC.
- Serving dashboards or Gold metrics. Step 7 consumes dimensions for Gold.
- Putting Silver event facts into Postgres. Postgres remains the dimension
  source and, later, a small serving store.

## 3. Postgres dimension model

Use a dedicated `dims` schema in the existing `game` database. All tables have
primary keys and explicit constraints; columns match the generator entities in
`generators/entities.py`.

| Table | Columns and constraints |
| --- | --- |
| `dims.players` | `player_id TEXT PRIMARY KEY`, `region TEXT NOT NULL`, `country TEXT NOT NULL`, `platform TEXT NOT NULL`, `account_created_at TIMESTAMPTZ NOT NULL`, `birth_year_bucket TEXT NOT NULL`, `email_hash TEXT NOT NULL`, `plan TEXT NOT NULL` |
| `dims.devices` | `device_id TEXT PRIMARY KEY`, `player_id TEXT NOT NULL REFERENCES dims.players(player_id) ON DELETE CASCADE`, `platform TEXT NOT NULL`, `operating_system TEXT NOT NULL`, `client_version TEXT NOT NULL` |
| `dims.game_modes` | `game_id TEXT NOT NULL`, `mode TEXT NOT NULL`, `max_team_size INTEGER NOT NULL CHECK (max_team_size > 0)`, `ranked BOOLEAN NOT NULL`, composite `PRIMARY KEY (game_id, mode)` (a game such as `arena` has multiple modes) |
| `dims.servers` | `server_id TEXT PRIMARY KEY`, `region TEXT NOT NULL`, `capacity INTEGER NOT NULL CHECK (capacity > 0)` |

Add an index on `dims.devices(player_id)` for joins and FK checks. No table or
column is created for `PlayerTruth` fields (`true_skill`, `activity_tier`,
`lifetime_days`, `cheater_type`, `cheat_intensity`).

DDL placement:

- Add an idempotent schema SQL file (for example
  `scripts/postgres_dims_schema.sql`) and apply it from the loader.
- Optionally include the same DDL in the Postgres init script so a fresh volume
  has empty dimension tables immediately; the loader must still create/ensure
  the schema because existing Postgres volumes are not re-initialized.

### Deterministic loader

Add `scripts/load_dims_postgres.py`:

1. Load the scenario config with `generators.config.load_config` (default
   `generators/scenarios/demo.yaml`, override with `--config`).
2. Call `generate_dimensions(config)` and expose only public fields:
   `players`, flattened `devices_by_player`, `modes`, `servers`.
3. In one Postgres transaction, refresh the four `dims` tables to match the
   generated scenario exactly: upsert current rows and delete keys absent from
   the scenario. This keeps reruns idempotent and visible atomically to readers.
4. Verify post-load row counts and foreign-key consistency before commit.
5. Print a compact summary (scenario, seed, row counts per table).

The loader uses the same connection settings as `scripts/smoke_postgres.py`
(`POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_USER`, `POSTGRES_PASSWORD`,
`POSTGRES_DB`, with the existing local defaults).

Add `make load-dims` (with optional `CONFIG=...`) wrapping the loader.

## 4. Delta dimension snapshots

Add a Spark batch job, `spark/batch/sync_dims.py`, invoked through a shell
wrapper that runs `spark-submit` on `spark-master` (same pattern as the Bronze
and Silver jobs). It reads the four Postgres tables through JDBC using the
internal container address `jdbc:postgresql://postgres:5432/game` and writes
Delta tables to MinIO.

### Recommended layout

| Layer | Path | Contract |
| --- | --- | --- |
| Bronze raw snapshot | `s3a://bronze/dim_players`, `dim_devices`, `dim_game_modes`, `dim_servers` | Append-only raw snapshot rows, plus lineage columns `snapshot_id`, `loaded_at`, `source_table` |
| Silver conformed dimension | `s3a://silver/dim_players`, `dim_devices`, `dim_game_modes`, `dim_servers` | One current row per primary key, typed and validated, overwritten only after a complete successful snapshot load |

The raw landing gives replay/audit history and a place to evolve into CDC
events later. The Silver current-state table is what analysts and Gold jobs
join; it contains no duplicate keys and always reflects the last complete
snapshot.

Snapshot rules:

1. Generate one `snapshot_id` per sync run (for example a UUID or UTC run
   timestamp) and stamp every raw row with it.
2. Read each Postgres table completely; validate expected schemas before
   writing.
3. Write raw Bronze rows idempotently using the existing Delta transaction
   app-ID pattern keyed by the sync run/batch, so a retried Spark write does
   not duplicate a snapshot.
4. Build Silver dimension tables from the raw snapshot (deduplicate/validate
   by primary key) and replace the current Silver table only after all four
   tables succeed. If any table fails, leave the previous Silver dimensions
   intact.
5. Do not include hidden truth columns or tables.

`sync_dims.py` needs the PostgreSQL JDBC driver (for example
`org.postgresql:postgresql:42.7.4` via `--packages`, or baked into the Spark
image if we prefer fewer Maven fetches per run).

### Alternative (simpler) option

If reviewer prefers fewer moving parts for Step 6, skip the Bronze raw
snapshot and have the JDBC job overwrite `s3a://silver/dim_*` directly, with a
load manifest table for history. Recommendation: keep the raw Bronze snapshot
because it aligns with the planned `bronze.dim_*` tables and makes the later
CDC switch much easier.

## 5. Joining dimensions to Silver events

Keep Silver event tables normalized; do not permanently copy player plan,
region or server capacity into every event row. Join dimensions at query or
Gold-build time so a dimension update does not require rewriting historical
facts.

Expected joins:

- `players` by `player_id` for region, country, platform and plan enrichment
  across session, match, gameplay, purchase and report events.
- `servers` by `server_id` for server region and capacity against
  `server_metrics` and `match_events`.
- `game_modes` by `game_id` for mode, team size and ranked context.
- `devices` by `device_id` where the event payload carries a device id.

Step 6 deliverable for this join:

- Add a Spark SQL/verification example that joins a Silver event table to the
  Delta dimensions (for example purchases enriched with player region/plan and
  matches enriched with server region/capacity).
- Include a dimension-coverage check in verification: keys referenced by
  Silver events should resolve to a dimension row, and counts should match
  Postgres-to-Delta row counts.
- Document that Step 6 uses the current snapshot; point-in-time historical
  joins require SCD Type 2 and arrive with CDC in Step 12.

## 6. Verification

Add `scripts/verify_dims.py` and `make verify-dims` to check:

1. Postgres `dims` row counts match generated dimensions exactly and include no
   hidden-truth fields.
2. Each Delta `silver/dim_*` table has the same row count and key sets as its
   Postgres source, with zero duplicate primary keys and expected column types.
3. Re-running `make load-dims` and `make sync-dims` is idempotent: Postgres
   counts stay stable and Silver dimensions stay stable (raw Bronze may retain
   one snapshot per run by design).
4. Foreign-key coverage holds: every `devices.player_id` resolves to
   `players`, and event-key coverage checks pass for the tested join keys.
5. The sample enrichment query returns rows and does not duplicate events
   (dimension joins are many-to-one).

Unit tests cover loader transformations (public fields only, deterministic
ordering/counts), dimension table schemas/paths, snapshot validation and the
verifier helpers.

## 7. Files and commands (proposed)

New/changed files:

- `scripts/postgres_dims_schema.sql` — idempotent `dims` DDL.
- `scripts/load_dims_postgres.py` — deterministic Postgres loader.
- `spark/dimensions_model.py` or `spark/batch/dimensions_model.py` — schemas,
  paths and DDL for dimension snapshot tables.
- `spark/batch/sync_dims.py` — Spark JDBC snapshot writer.
- `scripts/sync_dims.sh` — `spark-submit` wrapper.
- `scripts/verify_dims.py` — end-to-end dimension verification.
- `generators/tests/test_load_dims.py` and `spark/tests/test_dimensions.py`.
- `Makefile` targets and `docs/dimensions.md`.

Proposed commands:

```text
make load-dims [CONFIG=...]
make sync-dims
make verify-dims [CONFIG=...]
```

## 8. CDC migration path (deferred)

When Step 12 adds Debezium:

- Point Debezium at the existing `game.dims` tables using logical replication
  (`wal_level=logical` is already configured).
- Publish insert/update/delete changes to Kafka dimension topics.
- Append those changes to the existing `s3a://bronze/dim_*` tables, preserving
  the same public columns, and evolve `s3a://silver/dim_*` to apply changes
  (and optionally keep SCD2 history).
- Replace the scheduled JDBC `sync_dims` job; downstream joins and Gold jobs
  keep the same table names and column contract.

## 9. Decisions requested from review

1. **Two-layer snapshot vs direct Silver copy:** keep raw Bronze
   `bronze/dim_*` plus Silver current-state `silver/dim_*` (recommended), or
   write only `silver/dim_*` in Step 6?
2. **Refresh semantics:** exact mirror via upsert + delete missing in one
   transaction (recommended), or simple truncate-and-insert for the static demo?
3. **Where enrichment lives:** join dimensions at query/Gold time (recommended)
   versus materializing enriched Silver event tables in Step 6.
4. **JDBC driver packaging:** fetch `org.postgresql:postgresql` with
   `spark-submit --packages` (quick) or bake it into the Spark image (more
   reproducible, larger image)?

