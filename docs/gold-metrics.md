# Streaming Gold Metrics and Postgres Serving

Status: **Implemented (Steps 7–8, 2026-12-30)**

Steps 7–8 turn the typed, deduplicated Silver Delta tables into five live Gold
products and mirror them into Postgres serving tables for the Grafana dashboard
(see [serving-dashboard.md](serving-dashboard.md)).

```text
s3a://silver/session_events  ──► gold.live_ccu_1m        ──┐
s3a://silver/match_events   ──► gold.live_matchmaking_1m ─┤
s3a://silver/server_metrics ──► gold.server_health_1m    ─┤
s3a://silver/gameplay_events ─┐                            │
s3a://silver/reports         ─┴► gold.anti_cheat_flags   ─┤
s3a://silver/purchases       ──► gold.live_revenue_1m    ─┤
s3a://silver/dim_*           ──► current-snapshot joins   ─┤
                                                             ▼
                              Delta s3a://gold/*  +  Postgres serving.*
```

Hidden `PlayerTruth` fields are never read or written by Gold or serving
tables. Step 10 evaluates the flags against hidden truth offline; see
[ADR 0003](adr/0003-anti-cheat-rule-evaluation-and-thresholds.md).

## Streaming model

- **Source:** each Gold query reads its Silver Delta table(s) with Structured
  Streaming and `skipChangeCommits=true`, starting at Silver version `0` when
  the Gold checkpoint has no offsets yet.
- **Output mode:** `update` with `foreachBatch` so windows become visible as
  events arrive instead of waiting for the two-hour watermark to close them.
- **Checkpoints and identities:** `s3a://checkpoints/gold/<table>` stores the
  query checkpoint and a stable `_gold_stream_id` identity file.
- **Watermark:** default `2 hours`, matching the Silver lateness allowance
  (`--watermark-delay` overrides).
- **Windows:** one-minute tumbling event-time windows for the live metric
  tables (`--window-duration`), and one-hour tumbling windows for anti-cheat
  features (`--feature-window`).
- **Idempotent writes:** every batch has natural keys. Each micro-batch merges
  updates into its Delta Gold table first (`MERGE` on the Delta primary key),
  then upserts the same rows into Postgres in one transaction
  (`INSERT ... ON CONFLICT DO UPDATE`). If Postgres fails, the batch fails and
  Spark retries it safely.
- **Dimension enrichment:** current `s3a://silver/dim_*` snapshots are read as
  batch DataFrames inside `foreachBatch` (and reconciliation) and
  left-joined:
  - `game_modes`: `ranked`, `max_team_size` for matchmaking;
  - `servers`: canonical `region`, `capacity` for server health;
  - `players`: canonical `region`, `plan` for anti-cheat.
  Event fields remain the fallback when a dimension snapshot is absent. These
  are current-snapshot joins; historical SCD2 joins wait for CDC.

### Exact distinct counts in Structured Streaming

Spark rejects `countDistinct` in streaming aggregations. The one-minute
windows use bounded `size(collect_set(...))` aggregations to compute exact
distinct active sessions/players and match counts without relying on
approximate distinct counts. The window state is bounded by the watermark.

## Delta Gold tables

All tables live at `s3a://gold/<table>`, are non-append-only Delta tables, and
include `updated_at` (Gold write timestamp, UTC). Schemas, columns, primary
keys, and DDL are defined once in `spark/streaming/gold_model.py` and shared by
the job, reconciliation, and tests.

### `gold.live_ccu_1m`

Source: `silver.session_events`, grouped by one-minute window, `region`
(`ip_region`), and `platform`.

| Column | Type | Definition |
| --- | --- | --- |
| `window_start`, `window_end` | `TIMESTAMP` | 1-minute event-time window |
| `region`, `platform` | `STRING` | session event dimensions |
| `active_sessions`, `active_players` | `BIGINT` | distinct sessions/players with any session event in the window |
| `logins`, `logouts`, `heartbeats` | `BIGINT` | event-type counts |
| `updated_at` | `TIMESTAMP` | Gold write timestamp |

Primary key: `(window_start, region, platform)`.

Presence-based CCU: a session is active in each minute it emits a login,
heartbeat, or logout event. Exact interval-overlap CCU is deferred.

### `gold.live_matchmaking_1m`

Source: `silver.match_events`, grouped by one-minute window, `region`,
`game_id`, and `mode`, enriched from `dim_game_modes`.

| Column | Type | Definition |
| --- | --- | --- |
| `window_start`, `window_end` | `TIMESTAMP` | 1-minute event-time window |
| `region`, `game_id`, `mode` | `STRING` | match dimensions |
| `ranked`, `max_team_size` | `BOOLEAN`, `INT` | from `dim_game_modes`; `ranked` falls back to event value |
| `queue_joined` | `BIGINT` | `queue_joined` event count |
| `matches_found`, `matches_started`, `matches_ended` | `BIGINT` | distinct `match_id` per event type |
| `matches_in_progress` | `BIGINT` | `matches_started - matches_ended` for the window |
| `queue_time_samples` | `BIGINT` | non-null `queue_time_ms` on `match_found` |
| `queue_time_p50_ms`, `queue_time_p95_ms`, `queue_time_max_ms` | `DOUBLE` | percentile/max queue time from `match_found` |
| `updated_at` | `TIMESTAMP` | Gold write timestamp |

Primary key: `(window_start, region, game_id, mode)`.

`matches_in_progress` is the net lifecycle change in the window and can be
negative when matches started earlier end in this window. Point-in-time active
matches appear in `server_health_1m` from server snapshots.

### `gold.server_health_1m`

Source: `silver.server_metrics`, grouped by one-minute window and `server_id`,
enriched from `dim_servers`.

| Column | Type | Definition |
| --- | --- | --- |
| `window_start`, `window_end` | `TIMESTAMP` | 1-minute event-time window |
| `server_id`, `region`, `capacity` | `STRING`, `STRING`, `INT` | server identity plus dimension context/fallback |
| `snapshot_count` | `BIGINT` | metric snapshots in the minute |
| `ping_p95_ms` | `DOUBLE` | p95 ping |
| `tick_rate_avg_hz`, `packet_loss_avg_pct`, `cpu_avg_pct`, `players_avg` | `DOUBLE` | snapshot averages |
| `occupancy_pct` | `DOUBLE` | `100 * avg(player_count / capacity)` |
| `active_matches_avg`, `active_matches_max` | `DOUBLE`, `BIGINT` | snapshot active-match occupancy |
| `degraded_snapshots`, `degraded_seconds` | `BIGINT`, `DOUBLE` | degraded snapshot count and approximate seconds |
| `updated_at` | `TIMESTAMP` | Gold write timestamp |

Primary key: `(window_start, server_id)`.

`--snapshot-interval-seconds` defaults to `30` and only converts degraded
snapshot counts into approximate `degraded_seconds`.

### `gold.anti_cheat_flags`

Sources: `silver.gameplay_events` (`damage`, `kill`, `death`) and
`silver.reports` mapped from `target_id` to `player_id`. Both streams are
normalized and unioned, watermarked, then grouped by a tumbling window
(default one hour) and `player_id`, and enriched from `dim_players`.

| Column | Type | Definition |
| --- | --- | --- |
| `window_start`, `window_end` | `TIMESTAMP` | feature window |
| `player_id`, `region`, `plan` | `STRING` | player key plus current dimension context |
| `damage_events` | `BIGINT` | damage events |
| `shots_fired`, `shots_hit`, `accuracy` | `BIGINT`, `BIGINT`, `DOUBLE` | damage-event sums and ratio (0 when no shots) |
| `kills`, `deaths`, `headshots`, `headshot_rate` | `BIGINT`×3, `DOUBLE` | kill/death counts and headshot ratio |
| `pre_aimed`, `pre_aim_ratio` | `BIGINT`, `DOUBLE` | damage events with `pre_aimed=true` and ratio |
| `mean_reaction_ms` | `DOUBLE` | mean damage-event reaction time (nullable) |
| `reports_received` | `BIGINT` | report events targeting this player |
| `flag_aim`, `flag_info`, `flag_reported`, `flagged` | `BOOLEAN` | rule results |
| `flag_reasons` | `ARRAY<STRING>` | deterministic reason codes |
| `updated_at` | `TIMESTAMP` | Gold write timestamp |

Delta primary key: `(window_start, player_id)`; Delta retains per-window
history.

Default rule thresholds (all overridable by CLI/`stream_gold.sh` env and tuned
against hidden truth in Step 10):

- sample gate: `damage_events >= 8`;
- `flag_aim`: accuracy `>= 0.45`, headshot rate `>= 0.45`, or mean reaction
  time `<= 350 ms`;
- `flag_info`: pre-aim ratio `>= 0.40` or mean reaction time `<= 350 ms`;
- `flag_reported`: `reports_received >= 3` (independent of the sample gate);
- reason codes in order: `aim:accuracy`, `aim:headshot`, `aim:reaction`,
  `info:pre_aim`, `info:reaction`, `reported`.

### Anti-cheat evaluation (Step 10)

`make evaluate-anti-cheat` (add `TUNE=1` for the threshold grid search) runs a
Spark export job to read only production feature/flag rows from
`gold.anti_cheat_flags`, then generates hidden `PlayerTruth` from the scenario
config in the host process. Hidden truth is never written to MinIO, Delta,
Postgres, Kafka, or logs; only aggregate confusion metrics and threshold
recommendations are emitted. See
[ADR 0003](adr/0003-anti-cheat-rule-evaluation-and-thresholds.md) for the
baseline-vs-tuned precision/recall results and the small-fixture caveat.

On the deterministic fixture, the tuned defaults improved player-level
`flagged` precision from `0.474` to `0.692` at `0.600` recall (F1 `0.529` to
`0.643`) and reduced false positives on non-cheaters from 10 to 4. Existing
local Gold rows built before Step 10 retain their previous flags until rebuilt
or replayed.

### `gold.live_revenue_1m`

Source: `silver.purchases` (`purchase` and `refund` events), grouped by
one-minute window, `region`, `platform`, and `currency`. No dimension
enrichment is required.

| Column | Type | Definition |
| --- | --- | --- |
| `window_start`, `window_end` | `TIMESTAMP` | 1-minute event-time window |
| `region`, `platform`, `currency` | `STRING` | event dimensions |
| `purchase_count` | `BIGINT` | `purchase` event count |
| `refund_count` | `BIGINT` | `refund` event count |
| `gross_revenue_cents` | `BIGINT` | sum of `amount_cents` on `purchase` events (0 if none) |
| `refund_amount_cents` | `BIGINT` | sum of `amount_cents` on `refund` events (0 if none) |
| `net_revenue_cents` | `BIGINT` | `gross_revenue_cents - refund_amount_cents` |
| `updated_at` | `TIMESTAMP` | Gold write timestamp |

Primary key: `(window_start, region, platform, currency)`.

Amounts stay in integer minor units (cents) and are never summed across
currencies. Refunds are separate events in their own window, so
`net_revenue_cents` can be negative when a minute has refunds but no purchases.

## Postgres serving schema

The existing `game` database gains a `serving` schema (separate from `dims`)
defined idempotently in `scripts/postgres_serving_schema.sql` and mounted into
fresh Postgres init as `03-serving-schema.sql`. The Gold job also applies the
DDL at startup, so an existing volume is upgraded safely.

| Postgres table | Primary key | Contract |
| --- | --- | --- |
| `serving.live_ccu_1m` | `(window_start, region, platform)` | mirrors `gold.live_ccu_1m` |
| `serving.live_matchmaking_1m` | `(window_start, region, game_id, mode)` | mirrors `gold.live_matchmaking_1m` |
| `serving.server_health_1m` | `(window_start, server_id)` | mirrors `gold.server_health_1m` |
| `serving.anti_cheat_flags` | `player_id` | latest window per player |
| `serving.live_revenue_1m` | `(window_start, region, platform, currency)` | mirrors `gold.live_revenue_1m` |

For the four live metric tables, each batch upserts all changed window rows
by natural key. For `anti_cheat_flags`, Delta keeps per-window history while
Postgres keeps one row per player; the conflict update includes
`WHERE EXCLUDED.window_start >= serving.anti_cheat_flags.window_start` so older
windows never overwrite newer state.

The Spark image installs `psycopg[binary]==3.3.10` for driver-side writes and
copies the serving DDL into `/opt/app/scripts/`. `scripts/stream_gold.sh` runs
with `SPARK_INCLUDE_KAFKA=0` and the PostgreSQL JDBC package.

## Commands

```bash
make up-core                       # rebuild image if Dockerfile/app changed
make topics
make smoke-minio                   # creates bronze/silver/gold/checkpoints buckets
make stream-gold                   # live all five Gold queries (10s trigger)
make stream-gold ONCE=1            # bounded catch-up then exit
make stream-gold TARGET=anti_cheat_flags ONCE=1
make verify-gold                   # full Gold verification on Silver fixture
make evaluate-anti-cheat           # hidden-truth anti-cheat report
make evaluate-anti-cheat TUNE=1    # include deterministic threshold search
make smoke-grafana                 # Grafana health, datasource and dashboard
```

`stream-gold` supports overrides such as `TARGET`, `ONCE`, `WATERMARK_DELAY`,
`TRIGGER_INTERVAL`, `STARTING_VERSION`, `WINDOW_DURATION`, `FEATURE_WINDOW`,
`SNAPSHOT_INTERVAL_SECONDS`, and the anti-cheat threshold variables
(`MIN_DAMAGE_EVENTS`, `AIM_ACCURACY_THRESHOLD`,
`AIM_HEADSHOT_RATE_THRESHOLD`, `REACTION_TIME_THRESHOLD_MS`,
`INFO_PRE_AIM_RATIO_THRESHOLD`, `MIN_REPORTS`). Equivalent command-line flags
exist on `spark/streaming/run_gold.py`.

Note: `gold` bucket creation is part of the existing `make smoke-minio` bucket
setup; `verify_gold.py` also ensures the `gold` bucket exists before its run.
`serve`/`topic` bucket/secret values come from `.env`, never committed.

## Verification

The reproducible fresh sequence is:

```bash
make nuke && make up-core && make topics
make verify-silver
make verify-dims
make verify-gold
```

`make verify-gold` requires the deterministic Silver fixture
(`generators/scenarios/verify_step5.yaml`) and dimensions loaded by
`make verify-dims` (it does not reset the stack itself). It checks that Gold
Delta tables, Gold checkpoints, and serving rows start empty, then:

1. runs `stream_gold.sh` once for all five Gold targets;
2. recomputes expected Gold aggregates from Silver using the shared
   `spark/gold_metrics.py` transformations and compares Delta counts, schemas,
   natural keys, duplicate/null keys, metric values (exact counts, float
   tolerance), and absence of hidden truth columns;
3. compares Postgres `serving.*` columns/counts/keys against Delta and checks
   `serving.anti_cheat_flags` equals the latest Delta window per player;
4. asserts every table is populated and at least one player is flagged;
5. reruns `stream-gold ONCE=1` and verifies Delta counts/key checksums/full
   row checksums, Postgres serving rows, checkpoints, and stream identities are
   unchanged.

Observed on the current local fixture (the four Step 7 tables were verified by
`make verify-gold`; Step 8 added the fifth table and reconciled all five
against Delta and Postgres):

- `live_ccu_1m`: **178 rows**
- `live_matchmaking_1m`: **73 rows**
- `server_health_1m`: **173 rows**
- `anti_cheat_flags`: **54 rows**; with the Step 10 tuned defaults,
  **14 flagged windows across 13 players** (pre-Step-10 baseline: 24 flagged
  windows across 19 players)
- `live_revenue_1m`: **51 rows** (44 purchases, 23 refunds, net 27,641 cents)
- Total: **529 Gold rows**; Delta and Postgres matched for all five tables.

Unit tests live in `spark/tests/test_gold.py`,
`spark/tests/test_anti_cheat_evaluation.py`,
`generators/tests/test_verify_gold.py`,
`generators/tests/test_evaluate_anti_cheat.py`, and
`generators/tests/test_grafana_serving.py` (schemas/DDL consistency, thresholds
and reason edge cases, hidden-truth evaluation/tuning, Postgres upsert SQL,
reconciliation comparison, verifier helpers, and Grafana
provisioning/dashboard validation).

## Operational notes and deferred work

- Gold is derived from Silver, so start Silver (and dimension sync when using
  dimensions) before Gold. If the `gold` bucket is missing, create buckets with
  `make smoke-minio`.
- `make stream-gold` runs all selected queries in one Spark application; use
  `TARGET=...` for a single table. Live mode uses a processing-time trigger
  (default 10 seconds).
- Grafana provisioning and the live dashboard are implemented in Step 8; see
  [serving-dashboard.md](serving-dashboard.md).
- Airflow scheduling, Delta maintenance, daily batch rebuilds, quality gates,
  streaming reconciliation, and backfills are implemented in Step 9; see
  [batch-gold.md](batch-gold.md). Anti-cheat precision/recall evaluation and
  threshold tuning are implemented in Step 10; see
  [ADR 0003](adr/0003-anti-cheat-rule-evaluation-and-thresholds.md). Deferred:
  Debezium CDC / Schema Registry / hardening (Step 12).
