# Step 9 Proposal: Airflow Batch Gold, Quality Gates, and Backfill

Status: **Accepted (2026-12-30)**

Date: 2026-12-30

## Concise description

Step 9 replaces the Airflow smoke DAG with scheduled PySpark batch jobs:
hourly Delta compaction/optimization, daily batch Gold rebuilds from Silver
(`gold.retention_cohorts`, `gold.monetization_daily`,
`gold.matchmaking_quality_daily`), quality gates and streaming-vs-batch
reconciliation, plus a date-range backfill DAG. Batch Gold is written to Delta
under `s3a://gold/`; existing streaming Gold and Postgres serving/Grafana stay
unchanged.

## 1. Current state and purpose

Steps 0–8 provide:

- Bronze and Silver Delta tables with deterministic deduplication, quarantine,
  and dimension snapshots in `s3a://silver/dim_*`;
- five streaming Gold tables written to `s3a://gold/*` and mirrored to Postgres
  `serving.*` for Grafana;
- a running Airflow 3 stack (`compose/airflow.yml`) with only the
  `smoke_spark_batch` DAG, which verifies Airflow can submit a Spark job.

Missing for Milestone C is the batch path:

```text
Airflow scheduler
  ├── hourly ──► maintenance job ──► Delta OPTIMIZE + VACUUM
  ├── daily  ──► batch Gold job ──► gold.retention_cohorts
  │                                  gold.monetization_daily
  │                                  gold.matchmaking_quality_daily
  │                                     │
  │                                     ├──► quality gates
  │                                     └──► streaming-vs-batch reconciliation
  └── manual ──► backfill DAG (inclusive UTC date range) ──► same batch jobs
```

## 2. Goals and non-goals

Goals:

1. Replace `smoke_spark_batch` with an hourly Delta maintenance DAG
   (`OPTIMIZE`, optional `ZORDER`, safe `VACUUM`).
2. Add daily batch Gold rebuilds from Silver for retention, ARPU/refunds, and
   matchmaking quality.
3. Add quality gates and a reconciliation job comparing batch results with
   streaming Gold estimates.
4. Add a backfill DAG that accepts an inclusive UTC date range and reuses the
   same batch code path idempotently.
5. Add deterministic tests, a verification command, Make targets, and docs.

Non-goals:

- Serving batch tables in Postgres/Grafana or changing the Step 8 dashboard.
- Currency conversion/FX; batch revenue remains grouped by `currency` and
  stored in integer cents.
- Additional batch tables from `data-design.md`
  (`server_incident_daily`, `moderation_reports_daily`,
  `cheater_features_daily`, `combat_balance_daily`, `player_profile_scd2`)
  unless requested during review.
- Anti-cheat precision/recall tuning (Step 10), Prometheus/alerting (Step 11),
  and Debezium CDC/SCD2 history (Step 12).
- Changing the semantics of the existing streaming Gold tables or deleting
  existing local data.

## 3. Airflow DAGs and execution model

### 3.1 DAG layout

Add DAG modules under `airflow/dags/` and remove `smoke_spark_batch.py`:

| DAG ID | Schedule (UTC) | Purpose |
| --- | --- | --- |
| `gold_maintenance_compaction` | `0 * * * *` (hourly) | Compact/optimize all known Delta tables and vacuum old files with a 7-day retention. |
| `gold_batch_daily` | `0 2 * * *` (daily) | Rebuild the three batch Gold tables for the previous complete UTC date (`{{ ds }}`), run quality gates, then reconcile against streaming Gold. |
| `gold_batch_backfill` | `None` (manual) | Accept `start_date` and `end_date` (ISO `YYYY-MM-DD`, inclusive, UTC) and run the same build → quality-gate → reconciliation chain for that range. |

Common rules:

- All schedules use `timezone=UTC`, `catchup=False`, and
  `max_active_runs=1`.
- A shared DAG helper configures `SparkSubmitOperator` (Spark master
  `spark://spark-master:7077`, Delta/S3A jars and MinIO S3A credentials) so DAG
  files do not duplicate conf dictionaries.
- Spark jobs live under `spark/batch/` with thin runner entrypoints
  (`run_batch_gold.py`, `run_batch_quality.py`, `run_batch_reconciliation.py`,
  `run_maintenance.py`).
- Ensure Airflow and Spark drivers/executors can import the same batch modules
  and dependencies: update `airflow/Dockerfile` / `compose/airflow.yml` as
  needed (for example app code path / `PYTHONPATH`), and keep `spark/Dockerfile`
  copying the full `spark/` package. Batch jobs should not require new
  non-Spark Python runtime dependencies beyond what the Spark image already
  provides.
- Batch writes are idempotent: output tables are Delta tables partitioned by
  `dt`, and each run overwrites only the requested date partitions
  (`partitionOverwriteMode=dynamic`). No streaming checkpoints are involved.
- `gold_batch_daily` task chain:
  1. `rebuild_batch_gold(date={{ ds }})`
  2. `quality_gates(date={{ ds }})`
  3. `reconcile_streaming_batch(date={{ ds }})`
- `gold_batch_backfill` task chain uses the same three stages with
  `start_date` / `end_date` passed through. The Spark job validates
  `start_date <= end_date` and rejects malformed/missing dates.
- `make smoke-airflow` is updated to verify DAG imports and run the maintenance
  DAG once via `airflow dags test` (the smoke Spark job/DAG is removed).

### 3.2 Batch job entry points and Make targets

Proposed operator commands (thin host wrappers around `spark_submit.sh`, same
pattern as `sync_dims.sh`):

```bash
make batch-gold START_DATE=2026-01-05 END_DATE=2026-01-05
make batch-quality START_DATE=2026-01-05 END_DATE=2026-01-05
make batch-reconcile START_DATE=2026-01-05 END_DATE=2026-01-05
make maintenance
make verify-batch
```

Airflow remains the scheduler/orchestrator; the Make targets allow direct
operator runs and are used by verification.

## 4. Batch Gold tables and contracts

All batch tables live at `s3a://gold/<table>`, are Delta tables partitioned by
`dt DATE`, and share a registry/model module
(`spark/batch/batch_gold_model.py`) with schemas, partition columns, primary
keys, and DDL-like metadata used by jobs, gates, reconciliation, and tests.

Common rules:

- `dt` is the UTC event date derived from event time:
  - retention: cohort date (UTC date of the player's first observed login);
  - monetization/matchmaking: activity date (UTC date of the event);
  - reconciliation: date being compared.
- All tables include `updated_at` (UTC Gold write timestamp). Reruns replace
  the affected `dt` partitions; business columns remain unchanged while
  `updated_at` may refresh.
- Counts and money are integer columns; rates/percentiles are `DOUBLE` and are
  `NULL` when their denominator is zero or not yet observable.
- No hidden `PlayerTruth` columns are read or written.
- Dimensions: revenue and retention use event fields for consistency with the
  streaming tables; matchmaking uses the current `silver.dim_game_modes`
  snapshot for `ranked`/`max_team_size` with event fallback (same pattern as
  streaming Gold).

### 4.1 `gold.retention_cohorts`

Grain / primary key: `(dt, region, platform)`, where `dt` is the cohort date.

Source: full `silver.session_events` (and, if needed, full Silver history to
identify first logins; output is limited to cohorts inside the requested date
range).

Definitions:

- A player's cohort date is the UTC date of their earliest accepted `login`
  event in Silver.
- Cohort `region` and `platform` are taken from that first login event
  (`ip_region`, `platform`).
- A player is retained on day N if they have any accepted session event on UTC
  date `dt + N`.
- Horizon rule: `dN_retained`/`dN_retention_rate` are `NULL` when the latest
  session event date in Silver is earlier than `dt + N`; this avoids reporting
  false zero retention for incomplete history.

| Column | Type | Definition |
| --- | --- | --- |
| `dt` | `DATE` | Cohort date (partition column) |
| `region`, `platform` | `STRING` | Cohort dimensions from first login |
| `cohort_players` | `BIGINT` | Distinct players whose first login date is `dt` |
| `d1_retained`, `d7_retained`, `d30_retained` | `BIGINT` | Distinct cohort players active on `dt + 1`, `dt + 7`, `dt + 30`; `NULL` if not observable |
| `d1_retention_rate`, `d7_retention_rate`, `d30_retention_rate` | `DOUBLE` | `dN_retained / cohort_players`; `NULL` if not observable or zero cohort |
| `updated_at` | `TIMESTAMP` | Gold write timestamp |

### 4.2 `gold.monetization_daily`

Grain / primary key: `(dt, region, platform, currency)` where `dt` is the
purchase/refund activity date. Rows are emitted for each key with at least one
purchase or refund event on `dt`.

Sources:

- `silver.purchases` (`purchase` and `refund` events) for revenue/counts,
  grouped by event `region`, `platform`, `currency`;
- `silver.session_events` for `active_players`, grouped by UTC activity date
  and event `ip_region`/`platform`. The same `active_players` value is repeated
  for each currency row of the same `(dt, region, platform)` because revenue is
  never summed across currencies.

| Column | Type | Definition |
| --- | --- | --- |
| `dt` | `DATE` | Activity date (partition column) |
| `region`, `platform`, `currency` | `STRING` | Event dimensions; currency is part of the key |
| `active_players` | `BIGINT` | Distinct players with any accepted session event on `(dt, region, platform)` |
| `paying_players` | `BIGINT` | Distinct players with a `purchase` event on `dt` for the key |
| `purchase_count` | `BIGINT` | Count of `purchase` events |
| `refund_count` | `BIGINT` | Count of `refund` events |
| `gross_revenue_cents` | `BIGINT` | Sum of `amount_cents` on `purchase` events |
| `refund_amount_cents` | `BIGINT` | Sum of `amount_cents` on `refund` events |
| `net_revenue_cents` | `BIGINT` | `gross_revenue_cents - refund_amount_cents` |
| `arpdau_cents` | `DOUBLE` | `net_revenue_cents / active_players`; `NULL` if `active_players = 0` |
| `arppu_cents` | `DOUBLE` | `gross_revenue_cents / paying_players`; `NULL` if `paying_players = 0` |
| `payer_conversion_rate` | `DOUBLE` | `paying_players / active_players`; `NULL` if `active_players = 0` |
| `refund_rate` | `DOUBLE` | `refund_count / purchase_count`; `NULL` if `purchase_count = 0` |
| `refund_amount_rate` | `DOUBLE` | `refund_amount_cents / gross_revenue_cents`; `NULL` if `gross_revenue_cents = 0` |
| `updated_at` | `TIMESTAMP` | Gold write timestamp |

Notes:

- Refunds are separate events and may reference purchases from earlier days;
  daily refund rates are based on events that occurred on `dt`, matching the
  live revenue stream's event-date semantics.
- `net_revenue_cents` can be negative on a day with refunds and no/insufficient
  purchases; it is not clamped.

### 4.3 `gold.matchmaking_quality_daily`

Grain / primary key: `(dt, region, game_id, mode)` where `dt` is the match-event
activity date.

Source: `silver.match_events`, enriched from `silver.dim_game_modes` on
`(game_id, mode)` for `ranked` and `max_team_size`; `ranked` falls back to the
event value when the dimension row is absent.

| Column | Type | Definition |
| --- | --- | --- |
| `dt` | `DATE` | Activity date (partition column) |
| `region`, `game_id`, `mode` | `STRING` | Event dimensions |
| `ranked` | `BOOLEAN` | From `dim_game_modes` with event fallback |
| `max_team_size` | `INT` | From `dim_game_modes`; nullable if missing |
| `queue_joined` | `BIGINT` | Count of `queue_joined` events |
| `matches_found` | `BIGINT` | Distinct `match_id` with a `match_found` event |
| `matches_started` | `BIGINT` | Distinct `match_id` with a `match_started` event |
| `matches_ended` | `BIGINT` | Distinct `match_id` with a `match_ended` event |
| `queue_time_samples` | `BIGINT` | Count of non-null `queue_time_ms` on `match_found` |
| `queue_time_p50_ms`, `queue_time_p95_ms` | `DOUBLE` | Daily queue-time percentiles; `NULL` if no samples |
| `queue_time_max_ms` | `DOUBLE` | Daily max queue time; `NULL` if no samples |
| `matches_start_rate` | `DOUBLE` | `matches_started / matches_found`; `NULL` if `matches_found = 0` |
| `matches_completion_rate` | `DOUBLE` | `matches_ended / matches_started`; `NULL` if `matches_started = 0` |
| `match_duration_p50_ms`, `match_duration_p95_ms` | `DOUBLE` | Daily percentiles of `duration_ms` on `match_ended`; `NULL` if no samples |
| `updated_at` | `TIMESTAMP` | Gold write timestamp |

### 4.4 `gold.streaming_batch_reconciliation`

Grain / primary key: `(dt, metric_group, dimension_key, metric_name)`.

The reconciliation job aggregates streaming Gold 1-minute tables to UTC dates
and compares them with the batch daily tables where the metric definitions are
directly comparable.

| Column | Type | Definition |
| --- | --- | --- |
| `dt` | `DATE` | Compared UTC date (partition column) |
| `metric_group` | `STRING` | `revenue` or `matchmaking` |
| `dimension_key` | `STRING` | Canonical key: `region|platform|currency` for revenue; `region|game_id|mode` for matchmaking |
| `metric_name` | `STRING` | Metric being compared |
| `batch_value` | `DOUBLE` | Batch Gold value |
| `streaming_value` | `DOUBLE` | Streaming Gold daily rollup |
| `absolute_delta` | `DOUBLE` | `batch_value - streaming_value` |
| `tolerance` | `DOUBLE` | Allowed absolute difference (default `0`) |
| `passed` | `BOOLEAN` | `abs(absolute_delta) <= tolerance` |
| `checked_at` | `TIMESTAMP` | Reconciliation run timestamp |

Initial compared metrics:

- **Revenue** (`gold.monetization_daily` vs daily rollup of
  `gold.live_revenue_1m`): `purchase_count`, `refund_count`,
  `gross_revenue_cents`, `refund_amount_cents`, `net_revenue_cents`
  (summed over 1-minute windows).
- **Matchmaking** (`gold.matchmaking_quality_daily` vs daily rollup of
  `gold.live_matchmaking_1m`): `queue_joined`, `queue_time_samples`
  (summed over 1-minute windows).

Not reconciled directly because they are not additive across 1-minute windows:
distinct match counts/day and percentile metrics are batch-only. If a streaming
row/table is missing for a date with batch rows, the streaming value is treated
as `0` and the comparison fails rather than silently skipping the date.
Reconciliation requires streaming Gold to have caught up through `dt`; operators
must run/catch up the streams before replaying a failed gate.

## 5. Quality gates

Add a quality-gate Spark job that runs after batch builds and fails the Airflow
task with a clear error summary if any check fails. Checks:

1. **Schema/registry**: expected columns present and typed as defined in the
   batch model for every rebuilt table.
2. **Key integrity**: no null or duplicate primary keys within each rebuilt
   `dt` partition; no rows for unexpected date partitions in the requested
   range.
3. **Value invariants**:
   - counts and revenue/refund amounts are non-negative (net revenue may be
     negative);
   - rates are between `0` and `1` when non-null;
   - queue/duration samples and percentiles satisfy `0 <= p50 <= p95 <= max`
     where present;
   - cohort/active/paying counts and denominators meet the nullability rules
     defined above.
4. **Completeness**: every batch table has rows for the requested date where the
   corresponding Silver source has events on that date (and no unexpected
   empty-date failures for tables whose source has no events).
5. **Reconciliation gate**: after the reconciliation task writes the table,
   verify every row for the requested date has `passed = TRUE`; any failure exits
   non-zero and names the offending metrics/keys.

Quality-gate output is written to the Airflow task log; no extra quality table
is required in this step.

## 6. Hourly compaction and optimization

Implement `spark/batch/maintenance.py` (`run_maintenance.py`) driven by a fixed
table registry (no arbitrary bucket discovery). It covers existing tables under:

- Bronze: six event tables, per-topic DLQs, raw dimension snapshots;
- Silver: six event tables, per-topic quarantines, current dimension tables;
- Gold: five streaming tables, three batch daily tables, and reconciliation.

Behavior:

- Skip tables that do not exist yet and log them.
- Run Delta `OPTIMIZE` on each existing table to compact small files.
  `ZORDER BY` is configured in the registry only for selected query-heavy
  tables (for example Silver event tables on region/platform/server or
  game/mode columns); tables not listed use plain `OPTIMIZE`.
- Run `VACUUM ... RETAIN 168 HOURS` (configurable, default 7 days) after
  optimization. Never vacuum checkpoint locations or table files still inside
  retention.
- Fail the task on real Spark/Delta errors; log per-table operation, duration,
  and status. The operation is safe to rerun and must not change table row
  contents/keys.
- Concurrency with live streaming is tolerated via Delta optimistic
  concurrency; a transient conflict fails the hourly task and is retried on the
  next run. This is acceptable for the local stack.

## 7. Backfill semantics

- `gold_batch_backfill` is manually triggered with `start_date` and `end_date`
  (inclusive UTC dates). Example:

  ```bash
  docker exec airflow-scheduler airflow dags trigger gold_batch_backfill \
    --conf '{"start_date":"2026-01-05","end_date":"2026-01-05"}'
  ```

- The batch job validates dates, rebuilds only the affected `dt` partitions for
  all three batch tables, then runs quality gates and reconciliation for the
  same range.
- Retention backfills use full Silver history to find first logins and compute
  the D1/D7/D30 horizons, but only emit cohort rows whose `dt` is inside the
  requested range.
- Re-running the same range is idempotent; overlapping or partial ranges
  produce the same rows for the covered dates.

## 8. Verification and tests

### 8.1 Unit tests

- Pure batch aggregation model/transforms with small DataFrames covering:
  retention cohort selection, D1/D7/D30 counts, horizon nulls, multiple
  regions/platforms;
  purchases/refunds, mixed currencies, zero denominators, refund-only days,
  ARPU/conversion/refund-rate null rules;
  matchmaking percentiles, distinct match counts, rates, dimension fallback.
- Reconciliation helper tests: matching values pass, drift above tolerance
  fails, missing streaming data treated as zero, tolerance override.
- Quality-gate tests: each failure mode (missing column, duplicate/null key,
  negative count, invalid rate, p50/p95 ordering, failed reconciliation).
- Maintenance registry/plan tests: missing tables skipped, correct optimize and
  vacuum retention settings; DAG schedule/config tests.

### 8.2 Integration verification

Add `scripts/verify_batch.py` / `make verify-batch` using the deterministic
`verify_step5.yaml` fixture after Silver, dimensions, and streaming Gold are
available:

```bash
make nuke && make up-core && make up-airflow && make topics
make verify-silver
make verify-dims
make verify-gold
make verify-batch
```

The verifier:

1. ensures the batch Gold tables and reconciliation table start empty;
2. runs the batch rebuild, quality gates, and reconciliation for the fixture
   date (through the same Spark submission path / Airflow task entry points);
3. recomputes expected batch metrics from Silver independently or with shared
   verified transforms and compares counts, schemas, keys, and values (rates and
   percentiles with explicit float tolerance);
4. asserts quality gates pass and reconciliation rows exist, are `passed`, and
   cover the revenue/matchmaking keys;
5. reruns the rebuild for the same date and confirms no duplicate rows and
   unchanged business rows (ignoring `updated_at`);
6. runs maintenance (`OPTIMIZE`/`VACUUM`) and confirms table business rows and
   keys are unchanged;
7. verifies backfill on the same date (and an invalid range fails) is
   idempotent, and that Airflow DAGs import and expose the expected schedules
   (`make smoke-airflow`).

Expected fixture note: the 3-hour Step 5 fixture covers one UTC date
(`2026-01-05`), so retention rows have `NULL` D1/D7/D30 horizons; revenue is
one `smoke`/`pc`/`USD` daily row matching the known 44 purchases, 23 refunds,
27,641 net cents; matchmaking has one daily row for the single mode. Multi-day
retention/backfill behavior is covered by unit tests with synthetic multi-day
DataFrames.

## 9. Files and commands

- `airflow/dags/` — remove `smoke_spark_batch.py`; add shared batch Spark
  helper and `gold_batch_daily.py`, `gold_batch_backfill.py`,
  `gold_maintenance_compaction.py`.
- `spark/batch/` — batch Gold model, daily aggregation jobs, quality gates,
  reconciliation, maintenance, and runner entrypoints.
- `spark/tests/test_batch_gold.py`, `spark/tests/test_batch_maintenance.py`,
  `spark/tests/test_batch_quality.py` — unit tests.
- `scripts/verify_batch.py`, batch shell wrappers — verification and manual
  commands.
- `Makefile` — `batch-gold`, `batch-quality`, `batch-reconcile`,
  `maintenance`, `verify-batch`; update `smoke-airflow`.
- `compose/airflow.yml` / `airflow/Dockerfile` — pass any needed env/config and
  ensure Airflow-submitted Spark jobs resolve the batch modules.
- `docs/batch-gold.md` — new guide for batch tables, DAGs, gates, backfill,
  maintenance, and verification.
- Update `docs/design_to_do.md`, `docs/architecture-overview.md`,
  `docs/data-design.md`, `docs/gold-metrics.md` (link/status only).

## 10. Resolved design decisions

Accepted on 2026-12-30 and implemented as proposed:

1. **Batch table scope**: implement exactly `gold.retention_cohorts`,
   `gold.monetization_daily`, `gold.matchmaking_quality_daily`, and
   `gold.streaming_batch_reconciliation`; defer the other `data-design.md`
   daily tables and `player_profile_scd2`.
2. **Retention definition**: first observed login date per player, event
   `ip_region`/`platform` dimensions, return = any accepted session event on
   `dt + N`, and `NULL` Dn values when data does not yet reach the horizon.
3. **Monetization definitions**: event-field dimensions, `currency` in the
   key, `ARPPU = gross revenue / paying players`,
   `ARPDAU = net revenue / active players`, `refund_rate = refund_count /
   purchase_count`, and `refund_amount_rate = refund_amount_cents /
   gross_revenue_cents`; `active_players` repeated per currency for a
   `(dt, region, platform)`.
4. **Reconciliation scope/tolerance**: compare additive revenue metrics and
   matchmaking `queue_joined`/`queue_time_samples` between batch and streaming
   with default zero tolerance; fail the DAG if streaming Gold is missing or
   behind. Percentiles and distinct daily match counts stay batch-only.
5. **Schedules/retention**: daily rebuild at `0 2 * * *` UTC for the previous
   UTC date; hourly maintenance at `0 * * * *` UTC; `VACUUM RETAIN 168 HOURS`;
   backfill dates inclusive UTC and a single Spark job per range.
6. **Serving**: keep batch Gold Delta-only for Step 9 (no Postgres/Grafana
   changes).

Implementation notes: the reconciliation quality gate runs as a fourth DAG
task (`verify_reconciliation`) after the reconciliation job writes rows; the
single DAG task chain is therefore rebuild → quality gates → reconcile →
verify reconciliation. `scripts/verify_batch.py` also accepts alternate
`--gold-root`/`--silver-root`/`--bronze-root` values for isolated
verification. See [batch-gold.md](batch-gold.md).
