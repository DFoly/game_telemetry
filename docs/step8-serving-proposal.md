# Step 8 Proposal: Serving Dashboard and Live Revenue

Status: **Accepted (2026-12-30)**

Date: 2026-12-30

## Concise description

Step 8 adds a provisioned Grafana service to `compose/core.yml` backed by the
existing Postgres `serving` schema, and completes the live dashboard data by
adding a fifth Gold/serving table, `live_revenue_1m`, from Silver `purchases`.
Grafana, its Postgres datasource, and its dashboard JSON all live in the repo
so `make up-core` delivers a reproducible live operations dashboard.

## 1. Current state and purpose

Steps 0–7 provide:

- `serving.live_ccu_1m`, `serving.live_matchmaking_1m`,
  `serving.server_health_1m`, and latest-per-player
  `serving.anti_cheat_flags`;
- Silver `purchases` with `purchase` and `refund` events carrying
  `amount_cents`, `currency`, `region`, and `platform`.

Step 8 adds the missing serving and presentation pieces:

```text
s3a://silver/purchases ──► gold.live_revenue_1m ──► serving.live_revenue_1m ─┐
serving.live_ccu_1m ─────────────────────────────────────────────────────────┤
serving.live_matchmaking_1m ─────────────────────────────────────────────────┤──► Grafana
serving.server_health_1m ────────────────────────────────────────────────────┤  (compose/core.yml)
serving.anti_cheat_flags ────────────────────────────────────────────────────┘
```

## 2. Goals and non-goals

Goals:

1. Add Grafana to `compose/core.yml` with Postgres `serving` as the datasource.
2. Provision a dashboard covering CCU, matchmaking queue latency, server
   health, flagged players, and live revenue.
3. Add `gold.live_revenue_1m` and `serving.live_revenue_1m` to the Step 7 Gold
   stream using the same idempotent Delta/Postgres upsert path.
4. Provide smoke/verification coverage, Make targets, and documentation.

Non-goals:

- Prometheus, Kafka lag, Spark/Airflow metrics, and alerting (Step 11).
- Authentication/SSO, TLS, HA, or external ingress; local Grafana with env-based
  admin credentials is sufficient.
- Currency conversion or FX normalization. Revenue is grouped by `currency`.
- Daily ARPU, retention, refund-rate reporting, or batch rebuilds (Step 9).
- Changes to the semantics of the existing four Gold/serving tables.

## 3. Grafana serving in `compose/core.yml`

Add a `grafana` service to the existing core Compose file:

- Pinned Grafana image, `container_name: grafana`, `lakehouse` network.
- Port `3000:3000` (host access at `http://localhost:3000`).
- `depends_on: postgres` with `condition: service_healthy`.
- Admin credentials read from `.env` (`GRAFANA_ADMIN_USER` /
  `GRAFANA_ADMIN_PASSWORD`; document defaults in README, never commit secrets).
- Persistent volume `grafana_data:/var/lib/grafana`; add `grafana_data` to the
  Compose volumes.
- Read-only mounts:
  - `../grafana/provisioning:/etc/grafana/provisioning:ro`
  - `../grafana/dashboards:/var/lib/grafana/dashboards:ro`

Provisioned repository files:

| File | Purpose |
| --- | --- |
| `grafana/provisioning/datasources/postgres.yml` | Postgres datasource using `postgres:5432`, `${POSTGRES_DB}`, `${POSTGRES_USER}`, `${POSTGRES_PASSWORD}`, `sslmode=disable`, default schema `serving`. |
| `grafana/provisioning/dashboards/dashboards.yml` | Loads dashboard JSON from `/var/lib/grafana/dashboards`. |
| `grafana/dashboards/game_telemetry.json` | The live operations dashboard. |

Dashboard defaults: UTC time, 10-second refresh, recent time range (for example
last 15 minutes), Postgres time-filter macros on `window_start`.

### Panels

| Panel group | Source table | Display |
| --- | --- | --- |
| Live CCU | `serving.live_ccu_1m` | Active players/sessions and logins/logouts over time, broken down by region/platform. |
| Matchmaking | `serving.live_matchmaking_1m` | Queue volume and p50/p95 queue time over time by region/game mode. |
| Server health | `serving.server_health_1m` | Ping p95, tick rate, packet loss, CPU, occupancy, and degraded seconds by server/region. |
| Flagged players | `serving.anti_cheat_flags` | Flagged-player count plus latest flagged player feed (player, region, plan, reasons, window time). |
| Revenue | `serving.live_revenue_1m` | Gross, refunded, and net revenue over time by currency/region/platform. |

Grafana queries `serving.*` only; it never reads Delta or Kafka directly.
Grafana shows no data until the streaming pipeline and generator are running.

## 4. Revenue table: `live_revenue_1m`

Add a fifth Gold target and matching Postgres serving table:

- Delta: `s3a://gold/live_revenue_1m`
- Checkpoint: `s3a://checkpoints/gold/live_revenue_1m`
- Serving: `serving.live_revenue_1m`
- Source: `s3a://silver/purchases` (`purchase` and `refund` events)
- One-minute event-time tumbling window with the existing 2-hour watermark and
  update-mode `foreachBatch` Delta `MERGE` then Postgres upsert.

Group by `(window_start, region, platform, currency)` so amounts in different
currencies are never summed together. All money columns remain in integer minor
units (cents), matching the generator and Silver contracts.

| Column | Type | Definition |
| --- | --- | --- |
| `window_start`, `window_end` | `TIMESTAMP` | One-minute event-time tumbling window |
| `region`, `platform`, `currency` | `STRING` | Purchase/refund event dimensions |
| `purchase_count` | `LONG` | Count of `purchase` events |
| `refund_count` | `LONG` | Count of `refund` events |
| `gross_revenue_cents` | `LONG` | Sum of `amount_cents` for `purchase` events |
| `refund_amount_cents` | `LONG` | Sum of `amount_cents` for `refund` events |
| `net_revenue_cents` | `LONG` | `gross_revenue_cents - refund_amount_cents` |
| `updated_at` | `TIMESTAMP` | Gold write timestamp |

Primary key: `(window_start, region, platform, currency)` in both Delta and
Postgres (serving mirrors the Gold window rows).

Notes:

- A refund occurs as a separate event in its own minute, so
  `net_revenue_cents` can be negative in a minute containing refunds but no
  purchases.
- No dimension enrichment is required; region, platform, and currency are
  already present on purchase/refund payloads.
- Implementation reuses the existing Gold registry:
  - add `LIVE_REVENUE_TABLE`, schema, keys, and serving DDL;
  - add `aggregate_live_revenue` in `spark/gold_metrics.py`;
  - add the `purchases` target spec in `spark/streaming/gold.py`;
  - update `scripts/postgres_serving_schema.sql`, Gold reconciliation
    expectations, and `spark/tests/test_gold.py`.
- Existing four Gold streams/checkpoints remain unchanged. Because
  `live_revenue_1m` is a new target, it starts from `startingVersion=0` and
  catches up existing Silver `purchases`; `make stream-gold` includes it by
  default.

## 5. Verification and commands

Verification additions:

- Extend `make verify-gold` / `scripts/verify_gold.py` to reconcile
  `live_revenue_1m` (Delta, batch recomputation from Silver, Postgres) and
  require clean state for the new table/checkpoint/serving rows.
- Add a Grafana smoke check (for example `scripts/smoke_grafana.py` and
  `make smoke-grafana`) that verifies `/api/health`, the provisioned Postgres
  datasource, and the provisioned dashboard can query `serving.*`.
- Unit tests for revenue aggregation edge cases (purchases only, refunds only,
  mixed currencies, net calculation), Gold schema/keys/DDL consistency, and
  Grafana provisioning/smoke helpers.

Live dashboard sequence:

```bash
make up-core                          # includes Grafana at http://localhost:3000
make topics
make smoke-minio
make load-dims
make sync-dims

# separate terminals
make stream-bronze
make stream-silver
make stream-gold
uv run python -m generators simulate --sink kafka --speed 1 --start now
```

Update docs (`design_to_do.md`, `docs/architecture-overview.md`,
`data-design.md`, `gold-metrics.md`) and add a Step 8 serving dashboard guide
with panel descriptions and the live run/stop instructions.

## 6. Files and commands

- `compose/core.yml` — Grafana service and volume.
- `grafana/provisioning/datasources/postgres.yml`.
- `grafana/provisioning/dashboards/dashboards.yml`.
- `grafana/dashboards/game_telemetry.json`.
- `scripts/smoke_grafana.py` — Grafana/datasource/dashboard check.
- `scripts/postgres_serving_schema.sql` — add `serving.live_revenue_1m`.
- `spark/streaming/gold_model.py`, `spark/gold_metrics.py`,
  `spark/streaming/gold.py` — add `live_revenue_1m` contract and stream.
- `spark/verification/reconcile_gold.py`, `scripts/verify_gold.py` — revenue
  reconciliation and verification.
- `spark/tests/test_gold.py`, `generators/tests/test_verify_gold.py` — tests.
- `Makefile` — Grafana smoke target; Gold targets include revenue by default.
- Docs updates listed above.

## 7. Resolved design decisions

All review points were answered on 2026-12-30:

1. **Gold stream:** `live_revenue_1m` joins the existing Gold stream as a
   fifth target, reusing `make stream-gold` and `make verify-gold`.
2. **Revenue contract:** confirmed as proposed — group by
   `(window_start, region, platform, currency)`, amounts in cents, net =
   gross − refunds, no FX conversion.
3. **Grafana credentials:** `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD`
   via `.env` with local defaults, served on port `3000` from
   `compose/core.yml`.

Implementation notes are recorded in [serving-dashboard.md](serving-dashboard.md)
and [gold-metrics.md](gold-metrics.md).
