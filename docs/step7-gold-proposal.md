# Step 7 Proposal: Streaming Gold Metrics and Serving Upserts

Status: **Accepted (2026-12-29)**  
Date: 2026-12-29

## Concise description

Step 7 turns the deduplicated, typed Silver tables into live Gold metrics:
1-minute event-time windows for CCU, matchmaking, and server health, plus
rolling per-player anti-cheat features and rule-based flags. Each Gold stream
upserts its window rows into Delta at `s3a://gold/<table>` and into Postgres
serving tables so Step 8 can build Grafana panels without reading the lake.

## 1. Purpose

The platform now has:

- Kafka → Bronze raw Delta tables;
- Bronze → typed, deduplicated Silver Delta tables;
- Postgres `game.dims` and Delta `s3a://silver/dim_*` dimension snapshots.

Step 7 derives the live operational products from Silver:

```text
s3a://silver/session_events ──► gold.live_ccu_1m       ──┐
s3a://silver/match_events  ──► gold.live_matchmaking_1m ─┤
s3a://silver/server_metrics ─► gold.server_health_1m   ──┤
s3a://silver/gameplay_events ─┐                         │
s3a://silver/reports         ─┴► gold.anti_cheat_flags  ─┤
s3a://silver/dim_*           ──► dimension enrichment   ─┤
                                                          ▼
                              Delta s3a://gold/*  +  Postgres serving.*
```

Gold reads the Silver Delta tables as streams rather than re-reading Bronze
or Kafka. Silver is already typed, validated, and deduplicated by `event_id`,
so Gold focuses on aggregation, windowing, and serving.

Hidden `PlayerTruth` remains outside the production path. Step 10 evaluates the
flags against it offline.

## 2. Goals and non-goals

Goals:

1. Implement one-minute event-time tumbling windows for:
   - `gold.live_ccu_1m`: active sessions/players, logins and logouts by region
     and platform;
   - `gold.live_matchmaking_1m`: queue volumes, queue-time p50/p95/max,
     matches found/started/ended, and net in-progress match change;
   - `gold.server_health_1m`: ping p95, tick rate, packet loss, CPU,
     occupancy, active matches, and degraded time.
2. Implement rolling per-player anti-cheat features and rule-based flags in
   `gold.anti_cheat_flags`, using gameplay events and reports.
3. Join current dimension snapshots where they enrich Gold output without
   copying dimension data into Silver facts.
4. Write every Gold stream through `foreachBatch`:
   - Delta `MERGE` upsert into `s3a://gold/<table>`;
   - transactional Postgres upsert into `serving.<table>`.
5. Keep processing idempotent, watermark-bounded, restart-safe, and testable
   with an end-to-end verifier and unit tests.

Non-goals for Step 7:

- Grafana panels and service configuration (Step 8).
- Airflow scheduling, compaction, daily rebuilds, backfills, and batch-vs-
  streaming reconciliation (Step 9).
- Anti-cheat precision/recall tuning against `PlayerTruth` (Step 10).
- Debezium CDC, Schema Registry, and chaos testing (Step 12).
- Daily Gold tables such as retention cohorts, ARPDAU, or SCD2 player
  profiles. Step 7 delivers the live streaming Gold contracts.

## 3. Streaming model

### Common mechanics

- **Source:** `spark.readStream.format("delta").load("s3a://silver/<topic>")`.
  Silver `MERGE`s are insert-only today, so use
  `.option("skipChangeCommits", "true")` to tolerate future non-append commits
  while reading the appended rows.
- **Fresh-start behavior:** if a Gold checkpoint has no `offsets` directory,
  read Silver from `startingVersion=0`; otherwise resume from the checkpoint.
  This mirrors the Silver Bronze-source pattern.
- **Checkpoints:** `s3a://checkpoints/gold/<table>` with a stable
  `_gold_stream_id` identity file.
- **Watermarks:** default `2 hours`, matching the Silver lateness allowance.
  One query can override with `--watermark-delay`.
- **Windows:** `window("event_time", "1 minute")` for live metrics;
  `window("event_time", "1 hour")` for anti-cheat features (configurable).
- **Output mode:** `update` mode with `foreachBatch`. Window rows become
  visible as events arrive and are updated as more data arrives; the dashboard
  does not wait for the two-hour watermark before showing a window. Events
  beyond the watermark are dropped, consistent with Silver's late-data policy.
- **Idempotent writes:** every batch has natural keys. Delta `MERGE` updates
  the matching rows; a Spark retry of the same micro-batch produces the same
  final rows. Postgres uses `INSERT ... ON CONFLICT ... DO UPDATE`.
- **Write order:** Delta commit first, then Postgres upsert. If Postgres fails,
  the batch fails and the checkpoint does not advance; the retried batch
  re-merges Delta idempotently and retries the Postgres upsert.

### Dimension enrichment

Gold jobs read the current `s3a://silver/dim_*` snapshots as batch DataFrames
inside `foreachBatch`/reconciliation and left-join them:

- `players`: canonical `region` and `plan` for anti-cheat output.
- `servers`: canonical `region` and `capacity` for server health.
- `game_modes`: `ranked` and `max_team_size` for matchmaking context.

Use event-provided fields as fallback (`coalesce(dim.region, event.region)`) so
Gold remains runnable before dimensions are loaded. These are current-snapshot
joins; historical SCD2 joins are deferred with CDC.

## 4. Gold table contracts

All Delta Gold tables live under `s3a://gold/<table>` as non-append-only Delta
tables so `MERGE` can update window rows. Schemas are defined once in
`spark/streaming/gold_model.py` and reused by the streaming job,
reconciliation, and Postgres DDL tests.

### 4.1 `gold.live_ccu_1m`

Source: `s3a://silver/session_events`.

Group by one-minute `window_start`/`window_end`, `region` (`ip_region`), and
`platform`.

| Column | Type | Definition |
| --- | --- | --- |
| `window_start`, `window_end` | `TIMESTAMP` | 1-minute event-time tumbling window |
| `region`, `platform` | `STRING` | session event region/platform |
| `active_sessions` | `LONG` | `countDistinct(session_id)` among all session events in the window |
| `active_players` | `LONG` | `countDistinct(player_id)` among all session events in the window |
| `logins`, `logouts`, `heartbeats` | `LONG` | event-type counts in the window |
| `updated_at` | `TIMESTAMP` | Gold write timestamp |

Primary key: `(window_start, region, platform)`.

`active_sessions`/`active_players` are presence-based: a session is active in
the minute in which it emits any login, heartbeat, or logout event. The
generator heartbeat cadence is about 60 seconds, so this tracks live presence
without unbounded per-session state. Exact interval-overlap CCU is deferred.

### 4.2 `gold.live_matchmaking_1m`

Source: `s3a://silver/match_events`.

Group by one-minute window, `region`, `game_id`, and `mode`; enrich `ranked`
and `max_team_size` from `silver.dim_game_modes` with event fields as fallback.

| Column | Type | Definition |
| --- | --- | --- |
| `window_start`, `window_end` | `TIMESTAMP` | 1-minute event-time tumbling window |
| `region`, `game_id`, `mode` | `STRING` | queue/match dimensions |
| `ranked` | `BOOLEAN` | from `game_modes` snapshot, fallback to event `ranked` |
| `max_team_size` | `INT` | from `game_modes` snapshot when available |
| `queue_joined` | `LONG` | count of `queue_joined` events |
| `matches_found` | `LONG` | `countDistinct(match_id)` for `match_found` |
| `matches_started` | `LONG` | `countDistinct(match_id)` for `match_started` |
| `matches_ended` | `LONG` | `countDistinct(match_id)` for `match_ended` |
| `matches_in_progress` | `LONG` | `matches_started - matches_ended` for the window |
| `queue_time_samples` | `LONG` | count of non-null `queue_time_ms` on `match_found` |
| `queue_time_p50_ms`, `queue_time_p95_ms` | `DOUBLE` | `percentile_approx(queue_time_ms, ...)` with `accuracy=10000` |
| `queue_time_max_ms` | `DOUBLE` | `max(queue_time_ms)` |
| `updated_at` | `TIMESTAMP` | Gold write timestamp |

Primary key: `(window_start, region, game_id, mode)`.

`matches_in_progress` is the net match-lifecycle change within the one-minute
window and can be negative when matches started earlier end in this window.
Point-in-time active matches are also measured from server snapshots in
`server_health_1m` (`active_matches_avg`/`max`); exact stateful match intervals
are deferred.

### 4.3 `gold.server_health_1m`

Source: `s3a://silver/server_metrics`.

Group by one-minute window and `server_id`; `region`/`capacity` come from
`silver.dim_servers` when present, falling back to the snapshot fields.

| Column | Type | Definition |
| --- | --- | --- |
| `window_start`, `window_end` | `TIMESTAMP` | 1-minute event-time tumbling window |
| `server_id`, `region` | `STRING` | server identity and canonical region |
| `capacity` | `INT` | server capacity (dimension or snapshot) |
| `snapshot_count` | `LONG` | number of 30-second snapshots in the minute |
| `ping_p95_ms` | `DOUBLE` | `percentile_approx(ping_ms, 0.95, 10000)` |
| `tick_rate_avg_hz` | `DOUBLE` | `avg(tick_rate_hz)` |
| `packet_loss_avg_pct` | `DOUBLE` | `avg(packet_loss_pct)` |
| `cpu_avg_pct` | `DOUBLE` | `avg(cpu_pct)` |
| `players_avg` | `DOUBLE` | `avg(player_count)` |
| `occupancy_pct` | `DOUBLE` | `100 * avg(player_count / capacity)` |
| `active_matches_avg`, `active_matches_max` | `DOUBLE`/`LONG` | snapshot active-match occupancy |
| `degraded_snapshots` | `LONG` | count of snapshots with `degraded=true` |
| `degraded_seconds` | `DOUBLE` | `degraded_snapshots * snapshot_interval_seconds` |
| `updated_at` | `TIMESTAMP` | Gold write timestamp |

Primary key: `(window_start, server_id)`.

`--snapshot-interval-seconds` defaults to `30` and is used only to convert
degraded snapshot counts to approximate seconds.

### 4.4 `gold.anti_cheat_flags`

Sources: `s3a://silver/gameplay_events` (only `damage`, `kill`, `death`) and
`s3a://silver/reports` mapped from `target_id` to `player_id`.

Normalize both streams into feature events with `(player_id, event_time,
kind, ...)`, union them, apply an event-time watermark, and group by a
one-hour tumbling window and `player_id` (window configurable with
`--feature-window`, default `1 hour`).

| Column | Type | Definition |
| --- | --- | --- |
| `window_start`, `window_end` | `TIMESTAMP` | feature window |
| `player_id`, `region`, `plan` | `STRING` | player key plus current dimension enrichment |
| `damage_events` | `LONG` | count of `damage` events |
| `shots_fired`, `shots_hit` | `LONG` | sums from `damage` events |
| `accuracy` | `DOUBLE` | `shots_hit / shots_fired` or `0` |
| `kills`, `deaths` | `LONG` | kill/death event counts |
| `headshots` | `LONG` | kill events with `headshot=true` |
| `headshot_rate` | `DOUBLE` | `headshots / kills` or `0` |
| `pre_aimed` | `LONG` | damage events with `pre_aimed=true` |
| `pre_aim_ratio` | `DOUBLE` | `pre_aimed / damage_events` or `0` |
| `mean_reaction_ms` | `DOUBLE` | `avg(reaction_time_ms)` over damage events |
| `reports_received` | `LONG` | report events targeting this player |
| `flag_aim` | `BOOLEAN` | aim-rule result |
| `flag_info` | `BOOLEAN` | information-rule result |
| `flag_reported` | `BOOLEAN` | report-rule result |
| `flagged` | `BOOLEAN` | `flag_aim OR flag_info OR flag_reported` |
| `flag_reasons` | `ARRAY<STRING>` | deterministic reason codes |
| `updated_at` | `TIMESTAMP` | Gold write timestamp |

Delta primary key: `(window_start, player_id)`. Delta retains per-window
history.

Initial rule defaults, all overridable by CLI flags and tuned in Step 10:

- sample gate: `damage_events >= 5`;
- `flag_aim`: accuracy `>= 0.45`, headshot rate `>= 0.30`, or mean reaction
  time `<= 350 ms`;
- `flag_info`: pre-aim ratio `>= 0.35` or mean reaction time `<= 350 ms`;
- `flag_reported`: `reports_received >= 2`;
- reason codes include `aim:accuracy`, `aim:headshot`, `aim:reaction`,
  `info:pre_aim`, `info:reaction`, `reported`.

These are explicitly baseline thresholds; Step 10 measures precision/recall
against `PlayerTruth` and writes the tuned thresholds to an ADR.

## 5. Postgres serving schema and upserts

Add a `serving` schema in the existing `game` database, separate from `dims`:

| Postgres table | Primary key | Contract |
| --- | --- | --- |
| `serving.live_ccu_1m` | `(window_start, region, platform)` | mirrors `gold.live_ccu_1m` |
| `serving.live_matchmaking_1m` | `(window_start, region, game_id, mode)` | mirrors `gold.live_matchmaking_1m` |
| `serving.server_health_1m` | `(window_start, server_id)` | mirrors `gold.server_health_1m` |
| `serving.anti_cheat_flags` | `(player_id)` | latest window per player for the flagged-player feed |

For the three live metric tables, Postgres mirrors the Gold window rows. For
`anti_cheat_flags`, Delta keeps every window, while Postgres stores one current
row per player; an upsert only replaces it when
`EXCLUDED.window_start >= current.window_start`.

Implementation:

- Add `scripts/postgres_serving_schema.sql` with idempotent `CREATE SCHEMA /
  CREATE TABLE` DDL, and mount it in Postgres init as
  `03-serving-schema.sql`.
- Add `spark/utils/postgres.py` for schema execution, connection handling, and
  parameterized `ON CONFLICT` upserts.
- Add `psycopg[binary]` to `spark/Dockerfile` (and copy the serving DDL into
  the Spark image) because `foreachBatch` runs in the Spark driver.
- Each batch writes Delta first, then opens one Postgres transaction and
  performs the upsert with `executemany`; batch sizes are aggregated window rows
  and remain small. A scalable future option is a JDBC staging table plus a
  server-side upsert, but the direct transaction is simpler for Step 7.
- Postgres connectivity uses container-internal defaults
  (`postgres:5432`, `POSTGRES_*` env vars), so `scripts/stream_gold.sh` uses
  the existing `spark_submit.sh` path with `SPARK_INCLUDE_KAFKA=0` and
  `org.postgresql:postgresql:42.7.4`.

## 6. Verification

Add `scripts/verify_gold.py`, `make verify-gold`, and a Spark reconciliation
job.

The verifier will:

1. Require core services, the deterministic Silver fixture
   (`generators/scenarios/verify_step5.yaml`), and dimensions loaded for that
   scenario; fail with instructions if Gold tables/checkpoints/serving tables
   are not in a clean starting state.
2. Run `make stream-gold ONCE=1` for all four Gold targets.
3. Recompute expected Gold aggregates from the same Silver fixture using
   shared aggregation functions, and compare Delta counts, natural keys,
   schemas, duplicate-key absence, and metric values (counts exact; floats
   within tolerance).
4. Compare Postgres `serving.*` against Delta: window tables match keys/counts;
   `serving.anti_cheat_flags` matches the latest window per player.
5. Assert all four tables are populated, no hidden `PlayerTruth` columns exist,
   and at least one player is flagged in the fixture.
6. Rerun `stream-gold ONCE=1` and verify Delta and Postgres are unchanged
   (idempotent; checkpoints and stream IDs unchanged).

A reproducible fresh verification sequence becomes:

```bash
make nuke && make up-core && make topics
make verify-silver
make verify-dims
make verify-gold
```

Unit tests cover pure Gold schema/path contracts, CCU/matchmaking/server
aggregation formulas, anti-cheat ratio/flag rules and threshold edge cases,
Postgres upsert SQL key handling, and verifier comparison helpers. Spark tests
remain deterministic and avoid requiring a live Spark session where possible.

## 7. Files and commands

New/changed files:

- `spark/streaming/gold_model.py` — Gold schemas, DDL, paths, window defaults,
  primary keys, and serving schema metadata.
- `spark/gold_metrics.py` — shared DataFrame transformations/aggregation
  helpers used by streaming and batch reconciliation.
- `spark/streaming/gold.py` plus `run_gold.py` — streaming job and
  `spark-submit` entrypoint.
- `spark/utils/postgres.py` — Postgres schema bootstrap and upsert helpers.
- `scripts/stream_gold.sh` — wrapper with Delta/Postgres packages and
  `SPARK_INCLUDE_KAFKA=0`.
- `scripts/postgres_serving_schema.sql` — idempotent `serving` DDL.
- `scripts/verify_gold.py` plus `spark/verification/reconcile_gold.py` and
  entrypoint — end-to-end verification.
- `spark/tests/test_gold.py`, `generators/tests/test_verify_gold.py` — tests.
- `docs/gold-metrics.md` — operational and metric definitions; update
  `docs/design_to_do.md`, `docs/data-design.md`, and
  `docs/architecture-overview.md`.
- `Makefile` — `stream-gold`, `verify-gold`; optional
  `stream-gold TARGET=... ONCE=1 TRIGGER_INTERVAL=... WATERMARK_DELAY=...`.
- `compose/core.yml` — mount `03-serving-schema.sql` on fresh Postgres init.
- `spark/Dockerfile` — add `psycopg[binary]` and serving DDL resource.

## 8. Resolved design decisions

All open questions were resolved on 2026-12-29 using the recommended option:

1. **Gold source and output mode:** read Silver Delta directly with
   `skipChangeCommits` and `update` output mode with idempotent upserts.
2. **Window metric semantics:** presence-based CCU and net in-progress matches
   per window; exact stateful interval tracking remains deferred.
3. **Anti-cheat window:** one-hour tumbling event-time windows (configurable),
   with per-window Delta history and latest per-player Postgres state.
4. **Serving schema name:** `serving` in the existing `game` database.
5. **Postgres write path:** psycopg transactional upserts in `foreachBatch`.
6. **Threshold configuration:** thresholds exposed as CLI/config defaults for
   tuning in Step 10.

Implementation notes are recorded in [gold-metrics.md](gold-metrics.md).
