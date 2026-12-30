# Batch Gold, Airflow, Quality Gates, and Backfill

Status: **Implemented (Step 9, 2026-12-30)**

Step 9 adds the Airflow-scheduled batch path on top of the streaming layer.
Daily Spark jobs rebuild Gold tables from Silver, validate them with quality
gates, and reconcile additive metrics against the streaming Gold tables.
Hourly maintenance compacts and vacuums the registered Delta tables.

```text
Airflow scheduler (airflow/dags)
  ├── gold_maintenance_compaction (hourly)
  │     └── run_maintenance.py ──► OPTIMIZE + VACUUM
  ├── gold_batch_daily (daily 02:00 UTC)
  │     └── rebuild_batch_gold ──► quality_gates ──►
  │         reconcile_streaming_batch ──► verify_reconciliation
  └── gold_batch_backfill (manual start_date/end_date)
        └── same four Spark stages for the requested UTC range
```

## Airflow DAGs

| DAG | Schedule | Behavior |
| --- | --- | --- |
| `gold_maintenance_compaction` | `0 * * * *` UTC | Runs `spark/batch/run_maintenance.py`: `OPTIMIZE` (with configured `ZORDER` columns), then `VACUUM ... RETAIN 168 HOURS` for every existing registered Delta table. Missing tables are skipped and logged. |
| `gold_batch_daily` | `0 2 * * *` UTC | Rebuilds the three daily batch Gold tables for the previous complete UTC date (`{{ ds }}`), runs batch quality gates, reconciles against streaming Gold, then verifies every reconciliation row passed. |
| `gold_batch_backfill` | Manual (`schedule=None`) | Accepts `start_date` and `end_date` (inclusive ISO `YYYY-MM-DD`, UTC) and runs the same rebuild → quality → reconciliation → verification chain. |

All DAGs use `catchup=False`, `max_active_runs=1`, and UTC start dates. Batch
Spark jobs are submitted by the shared helper
`airflow/dags/batch_spark.py`. `airflow/Dockerfile` and `compose/airflow.yml`
provide Spark/Java, the `spark` and `generators` mounts under `/opt/jobs`, and
`PYTHONPATH=/opt/airflow/dags:/opt/jobs`.

## Batch Gold tables

All batch tables live at `s3a://gold/<table>`, are Delta tables partitioned by
`dt` (`DATE`, UTC), and share schemas/keys in
`spark/batch/batch_gold_model.py`. Rebuilds use Delta `replaceWhere` for the
requested `dt` range, so reruns and backfills replace only the covered
partitions idempotently. `updated_at` (or `checked_at` on the reconciliation
table) is the audit timestamp excluded from business-row comparisons.

### `gold.retention_cohorts`

Grain / primary key: `(dt, region, platform)`, where `dt` is the cohort date
(UTC date of the player's earliest accepted `login` event in Silver).

| Column | Type | Definition |
| --- | --- | --- |
| `dt` | DATE | Cohort date (partition column) |
| `region`, `platform` | STRING | First-login `ip_region` and `platform` |
| `cohort_players` | BIGINT | Distinct players whose first login date is `dt` |
| `d1_retained`, `d7_retained`, `d30_retained` | BIGINT (nullable) | Cohort players with any accepted session event on `dt + 1`, `dt + 7`, `dt + 30`; `NULL` when the latest Silver session date has not reached that horizon |
| `d1_retention_rate`, `d7_retention_rate`, `d30_retention_rate` | DOUBLE (nullable) | Retained / cohort players; `NULL` when retained is `NULL` or cohort size is zero |
| `updated_at` | TIMESTAMP | Batch Gold write timestamp |

### `gold.monetization_daily`

Grain / primary key: `(dt, region, platform, currency)`, where `dt` is the
purchase/refund event date.

Sources:
- `silver.purchases` (`purchase` and `refund` events) for revenue/counts;
- `silver.session_events` for `active_players` on `(dt, region, platform)`.
  `active_players` is repeated for each currency row of the same
  `(dt, region, platform)`; currencies are never mixed.

| Column | Type | Definition |
| --- | --- | --- |
| `dt` | DATE | Activity date (partition column) |
| `region`, `platform`, `currency` | STRING | Event dimensions; currency is part of the key |
| `active_players` | BIGINT | Distinct players with any accepted session event on `(dt, region, platform)` |
| `paying_players` | BIGINT | Distinct players with a `purchase` event for the key |
| `purchase_count` | BIGINT | `purchase` event count |
| `refund_count` | BIGINT | `refund` event count |
| `gross_revenue_cents` | BIGINT | Sum of `amount_cents` on purchases |
| `refund_amount_cents` | BIGINT | Sum of `amount_cents` on refunds |
| `net_revenue_cents` | BIGINT | `gross_revenue_cents - refund_amount_cents` (can be negative) |
| `arpdau_cents` | DOUBLE (nullable) | `net_revenue_cents / active_players`; `NULL` if `active_players = 0` |
| `arppu_cents` | DOUBLE (nullable) | `gross_revenue_cents / paying_players`; `NULL` if `paying_players = 0` |
| `payer_conversion_rate` | DOUBLE (nullable) | `paying_players / active_players`; `NULL` if `active_players = 0` |
| `refund_rate` | DOUBLE (nullable) | `refund_count / purchase_count`; `NULL` if `purchase_count = 0` |
| `refund_amount_rate` | DOUBLE (nullable) | `refund_amount_cents / gross_revenue_cents`; `NULL` if `gross_revenue_cents = 0` |
| `updated_at` | TIMESTAMP | Batch Gold write timestamp |

Refunds are separate events and may refer to purchases from earlier dates;
daily refund rates follow event-date semantics.

### `gold.matchmaking_quality_daily`

Grain / primary key: `(dt, region, game_id, mode)`, where `dt` is the
match-event activity date. Source: `silver.match_events`, enriched from the
current `silver.dim_game_modes` snapshot on `(game_id, mode)` with event
fallback for `ranked`.

| Column | Type | Definition |
| --- | --- | --- |
| `dt` | DATE | Activity date (partition column) |
| `region`, `game_id`, `mode` | STRING | Event dimensions |
| `ranked` | BOOLEAN | From `dim_game_modes`, falling back to event `ranked` |
| `max_team_size` | INT (nullable) | From `dim_game_modes` |
| `queue_joined` | BIGINT | `queue_joined` event count |
| `matches_found`, `matches_started`, `matches_ended` | BIGINT | Distinct `match_id` per event type |
| `queue_time_samples` | BIGINT | Non-null `queue_time_ms` on `match_found` |
| `queue_time_p50_ms`, `queue_time_p95_ms`, `queue_time_max_ms` | DOUBLE (nullable) | Daily queue-time percentiles/max |
| `matches_start_rate` | DOUBLE (nullable) | `matches_started / matches_found`; `NULL` if found is zero |
| `matches_completion_rate` | DOUBLE (nullable) | `matches_ended / matches_started`; `NULL` if started is zero |
| `match_duration_p50_ms`, `match_duration_p95_ms` | DOUBLE (nullable) | Daily match duration percentiles from `match_ended.duration_ms` |
| `updated_at` | TIMESTAMP | Batch Gold write timestamp |

### `gold.streaming_batch_reconciliation`

Grain / primary key: `(dt, metric_group, dimension_key, metric_name)`.

The reconciliation job rolls streaming Gold daily and compares additive
metrics with the batch daily tables:

- `revenue` (`gold.monetization_daily` vs daily rollup of
  `gold.live_revenue_1m`): `purchase_count`, `refund_count`,
  `gross_revenue_cents`, `refund_amount_cents`, `net_revenue_cents`;
  `dimension_key = region|platform|currency`.
- `matchmaking` (`gold.matchmaking_quality_daily` vs daily rollup of
  `gold.live_matchmaking_1m`): `queue_joined`, `queue_time_samples`;
  `dimension_key = region|game_id|mode`.

| Column | Type | Definition |
| --- | --- | --- |
| `dt` | DATE | Compared UTC date (partition column) |
| `metric_group` | STRING | `revenue` or `matchmaking` |
| `dimension_key` | STRING | Canonical `|`-joined dimension key |
| `metric_name` | STRING | Compared metric |
| `batch_value`, `streaming_value` | DOUBLE | Batch and streaming values |
| `absolute_delta` | DOUBLE | `batch_value - streaming_value` |
| `tolerance` | DOUBLE | Allowed absolute delta (default `0`) |
| `passed` | BOOLEAN | `abs(absolute_delta) <= tolerance` |
| `checked_at` | TIMESTAMP | Reconciliation run timestamp |

A full outer join is used: a missing streaming key is treated as `0` and fails
rather than being silently dropped. Percentiles and distinct daily match counts
are batch-only because they are not additive across 1-minute windows.

## Quality gates

`spark/batch/batch_quality.py` runs the gates used by the DAGs and commands:

1. Schema/column order checks against the batch registry.
2. No hidden `PlayerTruth` columns (and no null/duplicate primary keys or rows
   outside the requested date range).
3. Value invariants: non-negative counts and amounts (net revenue may be
   negative); rates in `[0, 1]`; ratio nullability/equality with denominators;
   percentile ordering (`0 <= p50 <= p95 <= max`); cohort retained counts within
   cohort sizes.
4. Completeness: every source-active date (`first-login` date for retention,
   purchase/refund date for monetization, match-event date for matchmaking) has
   rows, and no rows exist for dates without source events.
5. Reconciliation gate: every reconciliation row for the date range must have
   `passed = true`; failures name the metric group, dimension key, metric name,
   batch/streaming values, delta, and tolerance.

Failures exit non-zero and print an actionable issue list. No extra quality
table is written.

## Delta maintenance

`spark/batch/maintenance.py` owns a fixed registry of existing Delta tables:

- Bronze: six event tables, per-topic `_dlq/<topic>`, raw `dim_*`;
- Silver: six event tables, per-topic `_dlq/<topic>`, current `dim_*`;
- Gold: five streaming tables and four batch tables.

Checkpoint locations are never touched. Maintenance skips tables that do not
exist (including tables under a missing bucket), validates configured `ZORDER`
columns, runs `OPTIMIZE` (with `ZORDER BY` for selected tables), then
`VACUUM ... RETAIN 168 HOURS` (configurable, at least 168 hours to preserve
Delta's safe retention minimum). Vacuum file listing/deletion parallelism is
bounded to the local cluster parallelism so tiny local tables do not spawn
thousands of no-op tasks. The operation is idempotent and does not change
business rows.

## Backfill

Trigger the manual DAG with inclusive UTC dates:

```bash
docker exec airflow-scheduler airflow dags trigger gold_batch_backfill \
  --conf '{"start_date":"2026-01-05","end_date":"2026-01-05"}'
```

Validation rejects malformed dates and `start_date > end_date`. Retention
backfills read full Silver history to find first logins and compute horizons,
but only emit cohort rows whose `dt` falls inside the requested range.

## Commands

```bash
make up-airflow

make batch-gold START_DATE=2026-01-05 END_DATE=2026-01-05
make batch-quality START_DATE=2026-01-05 END_DATE=2026-01-05
make batch-quality START_DATE=2026-01-05 END_DATE=2026-01-05 SCOPE=batch
make batch-quality START_DATE=2026-01-05 END_DATE=2026-01-05 SCOPE=reconciliation
make batch-reconcile START_DATE=2026-01-05 END_DATE=2026-01-05
make maintenance
make verify-batch
make smoke-airflow
```

`TOLERANCE` can be passed to `batch-reconcile` (default `0`).
`VACUUM_RETAIN_HOURS` can be passed to `maintenance` (default `168`).

## Verification

The reproducible fresh sequence is:

```bash
make nuke && make up-core && make up-airflow && make topics
make verify-silver
make verify-dims
make verify-gold
make verify-batch
make smoke-airflow
```

`make verify-batch` requires the completed Step 5/6/7/8 fixture and empty
batch Gold tables. It:

1. runs the batch rebuild for `2026-01-05` and batch quality gates;
2. runs streaming reconciliation and all-scope quality gates;
3. recomputes batch tables from Silver in Spark and compares schemas, counts,
   keys, checksums, and business values;
4. asserts the deterministic fixture totals (one monetization row:
   `44` purchases, `23` refunds, `57569` cents gross, `29928` refund cents,
   `27641` net cents) and non-empty retention/matchmaking/reconciliation rows;
5. reruns the same date (backfill idempotency) and verifies business rows and
   keys are unchanged;
6. runs Delta maintenance and verifies business rows are unchanged;
7. checks an invalid date range (`2026-01-06` to `2026-01-05`) is rejected.

### Observed on the deterministic fixture

On the Step 5/6/7/8 fixture dated `2026-01-05`:

| Table | Rows | Business totals |
| --- | ---: | --- |
| `gold.retention_cohorts` | 1 | 77 cohort players, D1/D7/D30 `NULL` (horizons not yet observable) |
| `gold.monetization_daily` | 1 | 44 purchases, 23 refunds, 57,569 gross cents, 29,928 refund cents, 27,641 net cents |
| `gold.matchmaking_quality_daily` | 1 | 174 queue joins, 13 matches found/started, 12 ended, 125 queue-time samples |
| `gold.streaming_batch_reconciliation` | 7 | 5 revenue + 2 matchmaking metrics, 0 failed |

The Spark recomputation job confirmed schemas, keys, checksums, and business
values matched the Delta tables, and the rerun/maintenance checks preserved
business rows and keys.

`make smoke-airflow` checks DAG import errors, confirms the three expected DAG
IDs exist, and executes `gold_maintenance_compaction` once via
`airflow dags test`.

`scripts/verify_batch.py` also accepts `--gold-root`, `--silver-root`, and
`--bronze-root` for isolated/non-destructive verification against copied
streaming Gold fixtures; the Spark scripts receive the corresponding
`GOLD_ROOT`, `SILVER_ROOT`, and `BRONZE_ROOT` environment variables.
