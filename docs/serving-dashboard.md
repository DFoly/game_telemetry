# Serving Dashboard (Grafana)

Status: **Implemented (Step 8, 2026-12-30)**

Step 8 adds a provisioned Grafana service to the core Compose stack and a fifth
live Gold/serving table for revenue. Grafana reads only Postgres `serving.*`;
it never queries Delta or Kafka directly.

## Architecture

```text
s3a://silver/purchases ──► gold.live_revenue_1m ──► serving.live_revenue_1m ─┐
serving.live_ccu_1m ─────────────────────────────────────────────────────────┤
serving.live_matchmaking_1m ─────────────────────────────────────────────────┤──► Grafana
serving.server_health_1m ────────────────────────────────────────────────────┤  (compose/core.yml)
serving.anti_cheat_flags ────────────────────────────────────────────────────┘
```

## Grafana service

`compose/core.yml` starts a `grafana` container on the `lakehouse` network:

- URL: `http://localhost:3000`
- Image: `grafana/grafana:11.6.0`
- Admin credentials: `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` from
  `.env` (local defaults `admin` / `admin`); change them in `.env` before
  `make up-core` if needed.
- `POSTGRES_DB`, `POSTGRES_USER`, and `POSTGRES_PASSWORD` are also passed into
  the container so the datasource provisioning file can interpolate them.
- Persistent volume: `grafana_data`.
- Read-only mounts:
  - `grafana/provisioning/` → `/etc/grafana/provisioning`
  - `grafana/dashboards/` → `/var/lib/grafana/dashboards`

| File | Purpose |
| --- | --- |
| `grafana/provisioning/datasources/postgres.yml` | Postgres datasource (`uid: game-postgres`) pointing at `postgres:5432`, database `game`, schema `serving`. |
| `grafana/provisioning/dashboards/dashboards.yml` | Dashboard file provider reading `/var/lib/grafana/dashboards`. |
| `grafana/dashboards/game_telemetry.json` | The provisioned **Game Telemetry - Live Operations** dashboard (`uid: game-telemetry`). |

The dashboard refreshes every 10 seconds, uses UTC, and defaults to the last
15 minutes. Because windows use event time, the generator must run with
`--start now` for the panels to move in real time.

### Dashboard panels

| Panels | Source table | Metrics |
| --- | --- | --- |
| Active players, logins/logouts | `serving.live_ccu_1m` | Active players by region, login/logout volume |
| Queue p50/p95, matchmaking volume | `serving.live_matchmaking_1m` | Queue latency and queue/start/end volume |
| Ping p95, load/packet loss, degraded seconds, tick rate | `serving.server_health_1m` | Server health and capacity signals |
| Flagged count, flagged player feed | `serving.anti_cheat_flags` | Latest flagged players and rule reasons |
| Net revenue, purchases/refunds, revenue totals | `serving.live_revenue_1m` | Per-currency gross/refund/net revenue and counts |

Revenue is grouped by `(window_start, region, platform, currency)` and stored
in integer cents; panels divide by 100 for display and never sum across
currencies. See [gold-metrics.md](gold-metrics.md) for the full revenue table
contract.

## Commands

```bash
make up-core            # starts Postgres, Kafka, MinIO, Spark, and Grafana
make smoke-grafana      # checks health, datasource connectivity, dashboard
```

`make smoke-grafana` verifies:

- Grafana `/api/health` reports `database=ok`;
- the provisioned Postgres datasource has the expected UID, type, URL, and
  database and passes Grafana's datasource health check;
- the dashboard is provisioned with all serving tables referenced and
  `$__timeFilter` used in panel queries.

`make smoke-all` includes `smoke-grafana` alongside the other service smoke
checks.

### Running the live dashboard

```bash
make up-core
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

Open `http://localhost:3000`, sign in with the Grafana admin credentials, and
open **Game Telemetry - Live Operations**. Stop a live stream with `Ctrl+C` in
its terminal; checkpointed/idempotent writes resume cleanly when restarted.
Use `make down` to stop infrastructure while preserving volumes and data.

## Verification and tests

- `make verify-gold` now reconciles all five Gold tables, including
  `live_revenue_1m`, against batch recomputation from Silver and Postgres
  serving.
- `make smoke-grafana` covers Grafana provisioning and connectivity.
- Unit tests cover Gold schema/key/DDL contracts and upsert SQL in
  `spark/tests/test_gold.py`, verifier helpers in
  `generators/tests/test_verify_gold.py`, and Grafana provisioning/dashboard
  validation in `generators/tests/test_grafana_serving.py`.
