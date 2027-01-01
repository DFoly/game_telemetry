# Data Design — Synthetic Game Telemetry

## 1. Purpose and scope

This document describes the synthetic data used by the game-telemetry project:
what events exist, how they model an online multiplayer game, how each event is
generated, and how the data is produced and mapped into the Delta Lake tables.

The generator is a deterministic, clock-driven Python/NumPy simulator in
`generators/`. It produces six event families (Kafka topics):

| Topic | Event types | Kafka key |
|---|---|---|
| `session_events` | `login`, `heartbeat`, `logout` | `player_id` |
| `match_events` | `queue_joined`, `match_found`, `match_started`, `match_ended` | `player_id` |
| `gameplay_events` | `damage`, `kill`, `death`, `score`, `item_use` | `player_id` |
| `server_metrics` | `snapshot` | `server_id` |
| `purchases` | `purchase`, `refund` | `player_id` |
| `reports` | `player_report` | `reporter_id` |

The use case is **live-ops telemetry and anti-cheat for an online multiplayer
game**: real-time CCU/matchmaking/server health, daily retention and
monetisation reporting, and detection of aim/information cheating.

Status note: the generator, validators, file backfill and Kafka replay tooling
are implemented. Bronze ingestion (including per-topic DLQ tables and Kafka
`dlq` publishing) is implemented in Step 3, the typed, deduplicated,
partitioned Silver layer with watermark quarantine is implemented in Step 5,
live Gold streaming with Postgres serving and the Grafana dashboard is
implemented in Steps 7–8, and Step 9 implements the batch Gold tables
`gold.retention_cohorts`, `gold.monetization_daily`,
`gold.matchmaking_quality_daily`, and
`gold.streaming_batch_reconciliation` with Airflow scheduling, quality gates,
backfill, and Delta maintenance. Other batch tables listed in section 5 remain
target contracts for later steps.

### Design principles

- **Stateful simulation, not independent random rows.** Players log in, queue,
  play matches, buy items and log out on a shared simulation clock. Events are
  correlated across time and entities (a match exists only because queued
  players were matched to a server).
- **Latent truth drives observable telemetry.** Hidden skill, activity tier,
  lifetime segment and cheater labels influence behaviour but are never written
  to event topics. This lets detection rules and analytics be evaluated against
  ground truth without leaking it into production data.
- **Messy delivery is modelled on the wire.** Duplicates, late data, clock
  skew, malformed JSON and schema-changed records are generated deliberately so
  the ingestion layer can be tested for reliability.
- **Reproducible by construction.** Runs are seeded and deterministic, with
  stable UUIDv5 identifiers derived from natural keys; the same scenario and
  run ID produce byte-identical output.
- **Privacy by construction.** No real PII is generated. `email_hash` is a
  synthetic SHA-256 value, and gameplay has no positions or coordinates.

### Common event envelope

Every Kafka value is UTF-8 JSON with the same envelope:

| Field | Meaning |
|---|---|
| `event_id` | UUIDv5 derived from `producer_id`, topic and a natural key (for example `<session_id>:heartbeat:<seq>`, `<match_id>:<player_id>:match_found`, `<server_id>:<timestamp>`). Retries and duplicates reuse it. |
| `event_type` | Event discriminator within the topic. |
| `event_time` | When the event happened (UTC). The event-time watermark column. |
| `ingest_time` | When the event entered the pipeline (UTC), including simulated delay, late flush and clock skew. Also used as the Kafka record timestamp. Always `>= event_time`. |
| `schema_version` | Contract version, currently `1` (configurable). |
| `producer_id` | Generator identity, e.g. `sim-local`. |
| `payload` | Topic/event-specific object. Pydantic models forbid unexpected fields. |

The Kafka **key** is the partitioning key and the Kafka **timestamp** is
`ingest_time`. Keying session, match, gameplay and purchase events by
`player_id` preserves per-player ordering within a partition; note that match
events for different players of the same match can land on different partitions,
so match-level analytics must join on `match_id`, not assume co-location.
Reports are keyed by `reporter_id` and server snapshots by `server_id`.

---

## 2. Events and how they map to the game use case

### 2.1 `session_events` — presence, engagement and retention

Common payload fields: `player_id`, `session_id`, `device_id`, `platform`,
`client_version`, `ip_region`.

| Event type | Additional fields | Game meaning | Use case |
|---|---|---|---|
| `login` | — | Client starts a play session on a device. | DAU, session starts, acquisition/retention cohorts, device/version adoption. |
| `heartbeat` | `heartbeat_seq` | Client is still online (~60 s cadence). | Online presence and CCU when logins/logouts are incomplete or clipped; session liveness. |
| `logout` | `reason`, `session_duration_ms` | Session ends normally (or after a match finishes). | Session length, churn/engagement, closing active-session intervals for CCU. |

Sessions are the denominator for concurrency and retention. A session is opened
by `login`, extended by heartbeats, and closed by `logout`. If a player is in a
match when their planned session ends, logout is deferred until the match ends;
if they are queued, logout cancels the queue ticket. Matches and partial
lifecycles can span the start/end of the publishing window, so streaming logic
must tolerate sessions without both boundaries.

### 2.2 `match_events` — matchmaking, match lifecycle and service load

Common payload fields: `player_id`, `session_id`, `game_id`, `mode`, `region`,
`ranked`.

| Event type | Additional fields | Game meaning | Use case |
|---|---|---|---|
| `queue_joined` | `queue_ticket_id` | Player enters a region/mode queue. | Queue volume, wait-time funnel, matchmaking demand by region/mode. |
| `match_found` | `queue_ticket_id`, `match_id`, `queue_time_ms`, `server_id` | Matchmaker forms a match and assigns a server. | Queue-time p50/p95/max, match formation, server assignment. |
| `match_started` | `match_id`, `team_id`, `server_id` | Match actually begins on the server. | Matches in progress, start delay, server occupancy, team size/balance checks. |
| `match_ended` | `match_id`, `team_id`, `server_id`, `duration_ms`, `won` | Match completes; winner and duration recorded per player. | Match duration, win/loss balance, completion rate, capacity release. |

Each stage is emitted once per player in the match, so a 5v5 match produces ten
player rows at each stage sharing one `match_id`. This supports both player-level
journeys and match-level reconstruction. Note that `match_found` counts players,
not matches; match counts should use `countDistinct(match_id)`. Queue-time
metrics are naturally per ticket/player and are taken from `match_found`.
`queue_time_ms` is the observed wait from that player's `queue_joined` to
`match_found`, which includes both skill-window waiting and any wait for server
capacity.

### 2.3 `gameplay_events` — combat telemetry and anti-cheat

Common payload fields: `player_id`, `session_id`, `match_id`, `team_id`,
`game_id`, `mode`, `region`, `server_id`.

| Event type | Additional fields | Game meaning | Use case |
|---|---|---|---|
| `damage` | `engagement_id`, `target_id`, `weapon`, `headshot`, `reaction_time_ms`, `pre_aimed`, `damage`, `shots_fired`, `shots_hit` | Attacker fires at an opponent. Emitted for every engagement. | Accuracy (`shots_hit / shots_fired`), headshot rate, reaction time, pre-aim rate, weapon balance. |
| `kill` | `engagement_id`, `victim_id`, `weapon`, `headshot`, `reaction_time_ms`, `pre_aimed`, `shots_fired`, `shots_hit` | Lethal engagement. | Kill conversion, kill distribution, anti-cheat features. |
| `death` | `engagement_id`, `killer_id`, `weapon`, `headshot` | Victim side of a lethal engagement. | Death/survivability stats, paired consistency with `kill`. |
| `score` | `points`, `reason`, `score_after` | Score awarded for a kill. | Match outcome validation, score progression, leaderboards. |
| `item_use` | `item`, `quantity` | Player consumes an in-match item. | Item meta/usage, loadout balancing. |

An engagement is grouped by `engagement_id`. Every engagement emits a `damage`
event; a lethal engagement additionally emits `kill` (attacker), `death`
(victim) and `score` (attacker), all with the same timestamp and engagement ID.
There is deliberately **no movement simulation**: no `position_sample`, no
coordinates and no impossible-movement checks. Anti-cheat scope is aim and
information advantages, observable through accuracy, headshot rate, reaction
time and pre-aim awareness.

### 2.4 `server_metrics` — operations and capacity health

One event type, `snapshot`, with payload fields: `server_id`, `region`,
`player_count`, `capacity`, `active_matches`, `cpu_pct`, `tick_rate_hz`,
`ping_ms`, `packet_loss_pct`, `degraded`.

Snapshots represent periodic time-series telemetry from each game server. They
are derived from actual match occupancy and configured incident modifiers, so
they correlate with match lifecycle events and explain degraded gameplay. Use
cases: server health dashboards, p95 latency/tick rate/packet loss, capacity
utilisation, incident detection and alerting.

### 2.5 `purchases` — monetisation and reconciliation

Common payload fields: `player_id`, `session_id`, `transaction_id`, `sku`,
`product_type`, `quantity`, `amount_cents`, `currency`, `region`, `platform`.

| Event type | Additional fields | Game meaning | Use case |
|---|---|---|---|
| `purchase` | `payment_method` | In-session purchase. | Revenue, conversion, ARPDAU/ARPPU, SKU mix, regional currency reporting. |
| `refund` | `reason` | Delayed refund of a previous purchase. | Refund rate, net revenue, fraud review, financial reconciliation. |

A refund carries the same `transaction_id`, SKU, amount, currency and other
purchase details as its original purchase, plus a reason. This makes net
revenue and purchase/refund linkage directly testable.

### 2.6 `reports` — community moderation and anti-cheat signal

One event type, `player_report`, with payload fields: `reporter_id`,
`target_id`, `match_id`, `game_id`, `mode`, `region`, `reason`, `source`
(`post_match`).

Reports are generated after a match by a player against an opponent. They
model community reports (griefing, abusive chat, aimbot, wallhack, etc.) and are
strongly enriched for hidden cheaters. They are a noisy secondary signal for
anti-cheat triage and moderation workflows, not proof of cheating on their own.

### 2.7 Dimensions and hidden ground truth

Reference data is generated alongside events but is **not** emitted to event
topics:

- `Player`: `player_id` (`p_000001`…), `region`, `country`, `platform`,
  `account_created_at`, `birth_year_bucket`, `email_hash`, `plan`
  (`free`/`plus`).
- `Device`: `device_id` (`<player_id>-d1`/`-d2`), `player_id`, `platform`,
  `operating_system`, `client_version`.
- `GameMode`: `game_id`, `mode`, `max_team_size`, `ranked`.
- `Server`: `server_id` (`<region>-srv-001`…), `region`, `capacity`.
- `PlayerTruth` (hidden): `player_id`, `true_skill`, `activity_tier`
  (`casual`/`regular`/`core`/`whale`), `lifetime_days`, `cheater_type`
  (`none`/`aim`/`info`), `cheat_intensity`.

These map to the Postgres `game.dims` tables (`players`, `devices`,
`game_modes`, `servers`), snapshotted into Delta `bronze.dim_*` / `silver.dim_*`
by the Step 6 JDBC job, with Debezium CDC into Kafka later. Hidden truth stays
out of the production pipeline; it can be landed separately in a controlled
evaluation table to score anti-cheat rules offline.

---

## 3. How the data is generated

### 3.1 Deterministic simulation core

The generator is a seeded discrete-event simulator, not a set of independent
row samplers:

- NumPy `PCG64` streams are derived from `seed` plus stable entity labels
  (for example `("session_plan", session_id)`), so each player/session/day is
  independent of iteration order and locally reproducible.
- A min-heap priority scheduler executes callbacks in simulated time order.
- Events are scheduled to be published at their simulated `ingest_time`;
  warm-up events (before `start_time`) are simulated for state but not
  published, and events whose ingest time falls after the run end are clipped.
- Identifiers are UUIDv5 values, and all random draws are deterministic given
  the seed and natural keys.

Statistical distributions are used where they encode a realistic population
shape (skew, heavy tails, categorical mixes), while explicit state machines and
constraints are used where events must be logically consistent (match rosters,
server capacity, purchase/refund linkage).

### 3.2 Dimensions and hidden truth

| Attribute | Generation method | Why |
|---|---|---|
| Existing population count | Fixed configured count (demo: 28,000). | Gives a stable player base. |
| Account creation | Uniform over the configured history window (demo: 30 days before start). | Spreads account ages without an artificial boundary spike. |
| New signups | Configured signups/day, uniformly distributed and sorted over the run window (demo: 120/day). | Smooth acquisition inflow; new accounts receive a first session shortly after signup. |
| Region, platform, plan, activity tier, lifetime segment | Weighted categorical sampling from scenario weights. | Lets the population mix mirror a real game (e.g. 78% free / 22% plus; 50% casual / 3% whales). |
| Country, birth-year bucket, OS | Uniform choice from configured options. | Simple within-category variation; no behavioural effect. |
| Client version | Weighted categorical sampling. | Models several client versions coexisting on the network. |
| Latent `true_skill` | Normal(0, 1), clipped to [-3, 3]. | A bell-shaped latent ability trait: most players average, few outliers. Used by matchmaking and gameplay, not emitted. |
| Cheater label | Bernoulli prevalence (demo 1.2%), then aim vs info with 60/40 share; `cheat_intensity` Uniform(0.6, 1.0). | Realistic minority prevalence and a mix of cheating styles/strengths; hidden for offline evaluation. |
| Secondary device | Bernoulli 12%; secondary platform sampled from platform weights. | Some multi-device players; during sessions the primary device is chosen 85% of the time, otherwise secondary. |
| `email_hash` | Synthetic SHA-256 of seed/player/domain. | Non-PII placeholder for masked analyst views. |

### 3.3 Session lifecycle (`session_events`)

| Behaviour | Distribution / rule | Why |
|---|---|---|
| Lifetime eligibility | Player selects a lifetime segment by weight (quick churn 1 day, short 2–7, medium 8–30, long 31–365) with `lifetime_days` uniform in segment. | Produces high new-player churn and decaying retention cohorts. |
| Daily activity | Bernoulli `daily_play_probability` per activity tier (casual 0.22 → whale 0.92), multiplied by weekend multiplier (1.15) on local Sat/Sun, capped at 1. New signups are forced active on signup day. | Heavy-tailed engagement: few players generate most sessions. Weekend lift and local time zones create realistic CCU cycles. |
| Sessions per day | Categorical from tier `session_count_probs` (1–4 sessions). | Captures casual single-session players and core players with multiple sessions. |
| Session start time | Hour sampled from 24 local-time `hour_weights` (evening peak), minute/second uniform; converted from the region's timezone to UTC. | Produces local-evening CCU peaks in different regions rather than a single UTC spike. |
| Session duration | Log-normal with median 35 min, sigma 0.55, clipped to [2, 240] min. | Right-skewed durations: many short sessions, occasional long ones. |
| Rest between sessions | Uniform 3–30 min; sessions are dropped if they overlap the player's busy-until time. | Prevents impossible overlapping sessions. |
| Heartbeats | Every 60 s ± 5 s uniform jitter; `heartbeat_seq` starts at 1 and increments. Continues while a session is in a match or logout is pending. | Realistic client liveness signal; supports CCU reconstruction when only heartbeats are present. |
| Logout | At planned session end, or after the current match ends; queued sessions cancel their ticket first. `session_duration_ms` is computed from login time. | Preserves lifecycle invariants: no logout mid-match, no orphaned queue tickets. |

### 3.4 Matchmaking and matches (`match_events`)

| Behaviour | Distribution / rule | Why |
|---|---|---|
| Queue consideration | After login, a player considers queueing after a Uniform 5–60 s delay; after a match, Uniform 15–180 s. At each consideration, joins with Bernoulli `queue_probability` (demo 0.75), and picks a mode by configured weights. | Not every session plays a match, and players take breaks between matches. |
| Queueing | Separate queue per `(region, mode)`. `queue_joined` carries a deterministic `queue_ticket_id`. Ticket times out silently after `max_queue_seconds` (300 s) and returns the session to idle (no timeout event exists). | Models region/mode pools and bounded queue patience. |
| Match formation | A 2 s matchmaker tick runs only when a queue has at least `2 * max_team_size` players. It anchors on the longest-waiting player, expands the skill window linearly from 0.5 to a cap of 2.5 at 0.03/s of wait, and selects the nearest-skill players. Selected players are sorted by hidden `true_skill` and alternated across two teams. | Skill matching improves with wait time, while off-peak/small pools wait longer; alternating sorted players balances teams. |
| Server assignment | Before forming, the matchmaker requires a server in the region with enough effective capacity (reserved + active). It prefers non-degraded servers, then lowest occupancy ratio, then `server_id`. Slots are reserved at `match_found`, activated at `match_started`, released at `match_ended`. | Prevents overbooking; healthy servers are preferred; occupancy changes track match lifecycle. |
| Match duration | Uniform 480–1800 s (8–30 min); match starts 6 s after `match_found`. | Bounded but varied match lengths; a fixed short loading/start delay. |
| Winner | Derived from gameplay team score, with team strength as tie-breaker, written to `match_ended.won`. Without gameplay enabled, a seeded 50/50 fallback is used. | Keeps match outcomes consistent with combat events rather than independent random booleans. |
| Events per stage | One event per player at found/started/ended, all sharing `match_id` and consistent team/server/region/mode. | Supports both player-level and match-level analytics. |

### 3.5 Gameplay, skill and cheaters (`gameplay_events`)

When a match starts, the generator pre-simulates the entire match into a
deterministic script of gameplay events inside the match window. Events are
sorted by `(event_time, event_type_order, natural_key)`.

**Combat pacing and selection**

- Expected engagements = `duration_minutes * players * engagements_per_player_minute`
  (demo 0.6/player/min), jittered by Uniform(0.85, 1.15), minimum 1.
- Engagement times are sorted Uniform draws across the match window (excluding
  the last ~1%).
- Team, attacker and victim are sampled with softmax/exponential weights over
  hidden skill and cheater power:
  - team attack weight = `exp(0.28 * team_power)`;
  - attacker weight = `exp(0.22 * skill + 0.15 * cheat_power)`;
  - victim weight = `exp(-0.12 * skill - cheat_survival)`.
  This makes stronger players and teams initiate and win more engagements,
  while weaker players are targeted more often.
- Weapons are weighted (`rifle` 45%, `smg` 25%, `shotgun` 15%, `sniper` 10%,
  `pistol` 5% in the demo); items are weighted (`medkit`, `utility`,
  `ultimate`). Item uses per player are Poisson with mean
  `duration_minutes * item_use_per_player_minute` (demo 0.2), placed at uniform
  times.

**Per-engagement model**

| Field | Distribution / formula | Why |
|---|---|---|
| Accuracy | `0.28 + 0.07 * skill + cheat_accuracy - latency_penalty + Uniform(-0.04, 0.04)`, clipped to [0.05, 0.98]. Then `shots_fired ~ Uniform{1..5}` and `shots_hit ~ Binomial(shots_fired, accuracy)`. | Skill raises precision; server latency lowers it; binomial hit counts produce integer shots with realistic noise. |
| Headshot | Bernoulli with chance `0.14 + 0.035 * skill + cheat_headshot` (clipped ≤ 0.98), only if `shots_hit > 0`. | Skill and aim cheats increase headshot share without making every shot a headshot. |
| Pre-aim | Bernoulli with chance `0.12 + 0.025 * skill + cheat_pre_aim` (clipped ≤ 0.98). | Observable awareness signal: information cheaters get a large pre-aim boost. |
| Reaction time | Normal(mean = `520 - 65 * skill - cheat_reduction + packet_loss_penalty`, sd 70 ms), floor 40 ms. | Bell-shaped human reaction times; skill and cheats shift the mean; packet loss adds delay. |
| Lethal kill | Bernoulli with probability `0.26 + 0.10 * (attacker_skill - victim_skill) + cheat_kill + 0.6 * (accuracy - 0.28) - 0.08 * victim_cheat_survival`, clipped to [0.03, 0.95]. A lethal engagement forces at least one hit. | Combines relative skill, accuracy and cheats; better players convert more, cheaters survive more. |
| Damage | Uniform integer in [15, 85] for non-lethal, [80, 125] for lethal. | Simple bounded damage spread; lethal hits are clearly higher-damage. |
| Events emitted | Always `damage`; if lethal, also `kill`, `death` and `score` (`score_per_kill` = 100, `score_after` monotonic). | Ensures paired gameplay invariants and a ground-truth-consistent winner. |

**Cheater effects**

Cheaters are hidden labels that modulate the formulas above through
`cheat_intensity`:

- **Aim cheaters** get bonuses to accuracy (+0.20), headshots (+0.25), faster
  reaction time (-100 ms) and kill probability (+0.18).
- **Information cheaters** get a large pre-aim bonus (+0.38), faster reactions
  (-55 ms), higher kill probability (+0.15) and higher survivability (+0.5).

Distributions intentionally overlap: a highly skilled normal player can look
like a mild cheater in one engagement. This is why anti-cheat should use
rolling per-player statistics (accuracy, headshot rate, reaction time,
pre-aim rate, kills/deaths, report rate) rather than flagging a single extreme
field.

**Server effects**

Incident modifiers on the match's server add latency and packet loss, which
slightly reduce accuracy and increase reaction time. This links server health
to gameplay quality.

### 3.6 Server metrics (`server_metrics`)

A snapshot is emitted for every server every 30 s from the publish window.
Occupancy is real: it comes from servers' active matches (reserved slots count
toward capacity but not yet toward active player count). Each metric combines
load, incident modifiers and a small deterministic Uniform noise (amplitude
configured per metric):

| Metric | Formula | Why |
|---|---|---|
| `cpu_pct` | `6 + utilization * 70 + noise(±1.5)`, clipped 0–100 | CPU rises with active load with small measurement jitter. |
| `tick_rate_hz` | `(60 - min(utilization, 1) * 6) * incident_tick_factor + noise(±0.4)`, floor 1 | Load and incidents lower simulation tick rate. |
| `ping_ms` | `22 + utilization^1.5 * 25 + incident_latency_add + noise(±4)` | Non-linear latency growth under load, plus configured incident latency. |
| `packet_loss_pct` | `0.15 + load^2 * 1.2 + incident_loss_add + noise(±0.15)`, clipped 0–100 | Packet loss grows sharply near saturation and during incidents. |
| `degraded` | True during an incident's time window | Explicit incident flag for alerts and healthy-server preference. |
| `player_count`, `active_matches`, `capacity` | Exact simulated active occupancy, active match count, configured server capacity | Ground-truth operational state for validation and dashboards. |

Incidents are configured time windows on a specific server that add latency,
packet loss, reduce tick rate and/or reduce effective capacity. Existing
matches stay on the server; new matches prefer healthy servers, and metrics show
the degradation. The demo has one 45-minute incident on `eu-west-srv-001`
starting 18 hours into the run.

### 3.7 Purchases and refunds (`purchases`)

| Behaviour | Distribution / rule | Why |
|---|---|---|
| Purchase count per session | Repeated Bernoulli with probability `min(1, session_purchase_probability * plan_multiplier * activity_multiplier)`, capped at 3 (demo base 0.04; free 1.0 / plus 2.5; casual 0.6 → whale 3.0). This is a truncated geometric-like count. | Most sessions buy nothing; paying and highly active players buy more; a few buy multiple times. |
| Purchase time | Uniform inside the session, excluding the final ~1%. | Purchases happen during play, not after logout. |
| SKU | Weighted categorical by configured SKU weights (cosmetic 45%, battle pass 25%, currency pack 20%, bundle 10%). | Realistic product mix. |
| Price | Uniform integer cents within the SKU's configured min/max range. | Simple catalogue variation; keeps amount/currency/SKU internally consistent. |
| Currency / payment | Currency from region (EUR/USD/SGD, default USD); payment method weighted (card 70%, wallet 22%, store credit 8%). | Regional pricing and payment-method mix. |
| Refund | Bernoulli 2% per purchase; delay Uniform 15–1440 min; reason weighted (requested 60%, accidental 30%, fraud 10%). Refund copies the purchase's `transaction_id` and details. | Low-rate delayed refunds test linkage, net revenue and late-arriving correction logic. |

### 3.8 Player reports (`reports`)

After `match_ended`, each player considers one opponent. Target selection is
weighted: hidden cheaters get weight 6.0 vs 1.0 for normal players. The report
probability is 2% for a normal target, multiplied by 10 (capped at 1) for a
cheater target. Report delay is Uniform 30–600 s after match end. Reasons use
different weighted sets: normal targets → `griefing` 45% / `abusive_chat` 35% /
`other` 20%; cheater targets → `aimbot` 55% / `wallhack` 35% / `other` 10%.
`source` is always `post_match`.

The enrichment is deliberate: reports are a useful corroborating anti-cheat
signal aligned with the hidden labels, while still being noisy (normal players
also get reported, and not every cheater is reported).

### 3.9 Delivery noise

Noise is applied per event deterministically from the seed and `event_id`. It
changes the wire value or ingest timestamp, while the generator keeps the
canonical parsed event for validation.

| Noise | Probability / distribution | Effect and purpose |
|---|---|---|
| Base ingest delay | Uniform 40–600 ms added to `event_time`. | Normal network/ingest latency; `ingest_time >= event_time`. |
| Late flush | Bernoulli 1%; adds Uniform 120–3600 s. | Models offline console/mobile buffering; tests event-time watermarks and late-data handling. |
| Producer clock skew | Bernoulli 1%; adds Uniform ±2000 ms. | Perturbs ingest timestamps; total delay is clamped ≥ 0 so time still moves forward. |
| Duplicate | Bernoulli 0.5%; re-emits after Uniform 100–3000 ms with the same `event_id`, key, wire value and Kafka timestamp. | Tests at-least-once idempotency/dedup by `event_id`. |
| Malformed JSON | 0.02%; truncated JSON with incomplete payload. | Tests poison-record handling and dead-letter routing without crashing streams. |
| Schema-changed | 0.02%; bumps `schema_version` by 1 and adds `payload.new_field = "unexpected"`. | Tests strict schema validation, schema evolution and quarantine of incompatible records. |

### 3.10 Demo scenario defaults

`generators/scenarios/demo.yaml` defines the reference run: seed `42`,
`producer_id: sim-local`, start `2026-01-09T00:00:00Z`, 48 h duration with
60 min warm-up; 28,000 existing players + 120 signups/day; 4 regions with 10
servers total; 4 platforms; 3 modes; 1.2% hidden cheaters; gameplay, purchases
and reports enabled; low-rate delivery noise enabled. All parameters are
scenario-configurable and covered by the generator tests.

---

## 4. How data is produced

### 4.1 Live and accelerated Kafka production

```bash
# Live 1x stream from current wall-clock time
uv run python -m generators simulate \
  --sink kafka --bootstrap-servers localhost:9094 \
  --start now --duration-hours 0.25 --speed 1

# Accelerated historical run
uv run python -m generators simulate \
  --sink kafka --bootstrap-servers localhost:9094 \
  --start 2026-01-09T00:00:00Z --duration-hours 48 --speed 0
```

`--speed 0` runs as fast as possible, `--speed 1` follows wall-clock pacing
after warm-up, and larger values accelerate. The Kafka sink publishes UTF-8
JSON to the six topics using the canonical key and `ingest_time` as the record
timestamp, with an idempotent producer (`acks=all`, idempotence enabled).
Producer clock skew and late flush mean Kafka arrival order is not guaranteed to
match event time.

### 4.2 Historical backfill path

The file sink writes the same records (including noisy wire values) to a
Hive-partitioned bronze-like directory:

```
<output-dir>/topic=<topic>/dt=<UTC event_time date>/part-<run_id>.jsonl
```

One JSON envelope per line. The partition date is derived from UTC
`event_time`, and files append; use a fresh directory for a clean experiment.
The historical workflow is:

1. `simulate --sink file` — deterministic backfill dump.
2. `validate-dump` — checks layout/partitions, envelopes, noise allowances,
   duplicate identity and cross-topic invariants.
3. `replay-dump` — replays parseable records to Kafka with their canonical key
   and original `ingest_time`, skipping corrupt (malformed/schema-changed)
   lines because they lack trustworthy key/timestamp. Duplicate normal records
   are replayed so the downstream pipeline still sees at-least-once noise.

This lets historical backfills and live streams converge on the same Kafka →
Spark path. `simulate` with the same scenario and run ID is byte-identical,
which supports reproducible backfill and streaming/batch reconciliation.

### 4.3 Smoke checks

`smoke-kafka` creates temporary topics for all six event families, runs a short
scenario, consumes every record and validates topic, key, producer, ingest
timestamp and event types. `--noise` additionally requires and verifies
duplicates, malformed JSON and schema-changed records.

---

## 5. Ingestion and Delta table mapping

The target lakehouse uses MinIO buckets `bronze`, `silver`, `gold` and
`checkpoints`, with all tables stored as Delta. Kafka is the single ingress
contract for both live and backfilled data:

```
Generator / replay
      │ JSON envelope, key, Kafka timestamp = ingest_time
      ▼
Kafka (six event topics) ──► Spark Structured Streaming
                                      │
                                      ├─ Bronze Delta (raw, per topic)
                                      │       └─ parse failures ──► Bronze DLQ Delta + Kafka DLQ
                                      ├─ validate / dedup / watermark
                                      │       └─ bad/late rows ──► Silver quarantine Delta + Kafka DLQ
                                      ├─ Silver Delta (typed, partitioned by dt, one row per event_id)
                                      └─ Gold Delta (1-min live metrics)
Airflow ──► PySpark batch ──► Gold rebuilds from Bronze/Silver (retention, revenue, reconciliation)
Gold ──► Postgres serving store ──► Grafana dashboard
```

### 5.1 Ingestion rules

- **One table per event family at Bronze and Silver**, not one table per
  `event_type`. All events in a topic share the envelope and partitioning;
  `event_type` discriminates payload variants. This keeps streaming schemas and
  partition layout simple.
- **Bronze is raw and append-only.** Preserve Kafka metadata (`topic`,
  `partition`, `offset`, Kafka timestamp), the Kafka key, the raw JSON value
  and processing metadata. Records that pass strict Pydantic parsing are
  appended to the topic's Bronze table; malformed, schema-changed and otherwise
  parser-invalid records are appended to the per-topic Bronze DLQ table
  (`s3a://bronze/_dlq/<topic>`) and published to Kafka `dlq` with the original
  bytes and headers. Bronze never modifies wire values and preserves generator
  duplicates at distinct Kafka offsets.
- **Silver is canonical and typed.** Read only the topic's Bronze table, parse
  and validate the flattened envelope and payload fields into typed columns
  (including `dt`, the UTC `event_time` date), and route parse failures,
  Silver validation failures (`ingest_time < event_time` and server-metrics
  occupancy/capacity invariants), and late records to the per-topic quarantine
  table (`s3a://silver/_dlq/<topic>`) plus Kafka `dlq`. Silver validation uses
  the shared contracts plus additional invariants. Deduplicate by `event_id`
  deterministically within a micro-batch and with a Delta `MERGE` that ignores
  existing identifiers; keep one canonical row per accepted `event_id`.
- **Watermark on `event_time`, deduplicate on `event_id`.** Late flushes can
  arrive up to the configured maximum late delay (the demo allows up to 1 hour,
  plus skew). Silver's persisted high watermark is the maximum accepted
  `event_time` already in the topic's Silver table; the default allowance is
  `2 hours` (`--watermark-delay`, for example `30 minutes`). New identifiers
  older than `high_watermark - delay` are routed to quarantine with
  `failed_stage=late` rather than silently dropped. Existing accepted IDs are
  ignored before late classification, so redeliveries never become quarantine
  rows. Initial load with an empty Silver table accepts all valid unique
  candidates. Delta `MERGE` on `event_id` makes following batches idempotent.
- **Event-time vs ingest-time.** All windows and partitions use `event_time`;
  `ingest_time` (also Kafka timestamp) is retained for latency, lag and
  arrival-order analysis. Do not order stateful processing solely by Kafka
  offset.
- **Schema changes are quarantined, not silently accepted.** Only the current
  version is parsed strictly; incompatible versions go to DLQ/quarantine until
  a migration is deployed. Bronze retains the original bytes.
- **Checkpoints live in `s3a://checkpoints/...`**, separate from table data;
  Delta tables live at `s3a://bronze/<table>`, `s3a://silver/<table>` and
  `s3a://gold/<table>`. Bronze and Silver checkpoints are layered
  (`s3a://checkpoints/bronze/<topic>`, `s3a://checkpoints/silver/<topic>`);
  invalid-record tables live under each layer's `_dlq/<topic>` prefix.

### 5.2 Table mapping

| Source events | Kafka topic | Bronze Delta table | Silver Delta table | Gold / serving / batch destinations |
|---|---|---|---|---|
| `login`, `heartbeat`, `logout` | `session_events` | `bronze.session_events` | `silver.session_events` | `gold.live_ccu_1m` (1-min CCU, active sessions/players by region/platform); `gold.session_summary_daily`; `gold.retention_cohorts` (D1/D7/D30) |
| `queue_joined`, `match_found`, `match_started`, `match_ended` | `match_events` | `bronze.match_events` | `silver.match_events` | `gold.live_matchmaking_1m` (queue p50/p95, matches in progress, starts/ends by region/mode); `gold.matchmaking_quality_daily` |
| `damage`, `kill`, `death`, `score`, `item_use` | `gameplay_events` | `bronze.gameplay_events` | `silver.gameplay_events` | `gold.anti_cheat_flags` (rolling per-player accuracy, headshot, reaction, pre-aim, kill/death stats); `gold.cheater_features_daily`; `gold.combat_balance_daily` |
| `snapshot` | `server_metrics` | `bronze.server_metrics` | `silver.server_metrics` | `gold.server_health_1m` (ping p95, tick rate, packet loss, CPU, occupancy, degraded); `gold.server_incident_daily` |
| `purchase`, `refund` | `purchases` | `bronze.purchases` | `silver.purchases` | `gold.live_revenue_1m` (1-min gross/refund/net revenue by region/platform/currency); `gold.monetization_daily` (daily revenue, ARPDAU/ARPPU, conversion, SKU/region mix) |
| `player_report` | `reports` | `bronze.reports` | `silver.reports` | `gold.anti_cheat_flags` (report-rate/corroboration signal); `gold.moderation_reports_daily` |
| Invalid / malformed / schema-changed records | `dlq` | per-topic Bronze DLQ `s3a://bronze/_dlq/<topic>` | per-topic quarantine `s3a://silver/_dlq/<topic>` for parse, Silver validation, or late failures | Kafka `dlq` retains original bytes plus source/failure headers; a logical shared dead-letter dataset can be materialized over `s3a://silver/_dlq/*` |
| Dimensions (`players`, `devices`, `servers`, `modes`) | Postgres `game.dims` (static Step 6; Debezium CDC planned) | `s3a://bronze/dim_*` append-only JDBC snapshots | typed current-state `s3a://silver/dim_*` tables | `gold.player_profile_scd2`; dimension joins for gold metrics; hidden `PlayerTruth` kept out of production |

Because Gold is derived, the event families map to specific metric tables:

- **`gold.live_ccu_1m`**: 1-minute event-time tumbling windows from
  `silver.session_events`, combining logins/logouts (and heartbeat presence
  where boundaries are clipped) into concurrent sessions/players, new sessions
  and logouts by region/platform.
- **`gold.live_matchmaking_1m`**: from `silver.match_events`, queue-time
  percentiles (p50/p95/max from `match_found.queue_time_ms` per ticket),
  matches found/started/ended using `countDistinct(match_id)`, and in-progress
  matches from started minus ended.
- **`gold.server_health_1m`**: 1-minute aggregates of 30 s snapshots from
  `silver.server_metrics` (p95 ping, avg tick rate, packet loss, CPU,
  occupancy/capacity, degraded duration by server/region).
- **`gold.anti_cheat_flags`**: stateful rolling per-player features from
  `silver.gameplay_events` (`sum(shots_hit)/sum(shots_fired)` accuracy,
  headshot rate, pre-aim rate, mean reaction time, kills/deaths, engagements),
  optionally enriched with `silver.reports` counts. Flagging uses z-scores /
  thresholds over rolling windows; hidden `PlayerTruth` is only joined in a
  separate offline evaluation, never in the production flag table.
- **`gold.live_revenue_1m`**: 1-minute windows from `silver.purchases`
  grouped by region, platform, and currency, with purchase/refund counts,
  gross revenue, refund amount, and net revenue in integer cents. Currencies
  are never mixed and refunds are separate events in their own window.
- **Step 7–8 live implementation:** `gold.live_ccu_1m`,
  `gold.live_matchmaking_1m`, `gold.server_health_1m`,
  `gold.anti_cheat_flags`, and `gold.live_revenue_1m` are streamed from Silver
  Delta with `update` mode and event-time watermarks, merged into Delta by
  natural key, and upserted through `foreachBatch` into Postgres `serving.*`.
  Postgres mirrors the four window tables and stores the latest anti-cheat
  window per player (`player_id` primary key); see
  [gold-metrics.md](gold-metrics.md) and
  [serving-dashboard.md](serving-dashboard.md).
- **Batch Gold rebuilds (Step 9):** Airflow-triggered PySpark jobs rebuild
  daily Gold tables from Silver:
  `gold.retention_cohorts` (first-login cohorts and D1/D7/D30 returns from
  sessions), `gold.monetization_daily` (purchases/refunds, ARPU/ARPPU,
  conversion and refund rates), `gold.matchmaking_quality_daily`, and
  `gold.streaming_batch_reconciliation` to compare additive streaming
  estimates with the batch rebuild (measuring drift from late data and
  duplicates). Quality gates, hourly Delta maintenance, and an inclusive
  date-range backfill DAG run from the same jobs; see
  [batch-gold.md](batch-gold.md). Still design targets:
  `gold.server_incident_daily`, `gold.moderation_reports_daily`,
  `gold.cheater_features_daily`, `gold.combat_balance_daily`,
  `gold.session_summary_daily`, and `gold.player_profile_scd2` (to be built
  from the dimension stream rather than event topics).

### 5.3 Operational expectations this design supports

- **Duplicate safety**: Bronze keeps duplicates; Silver guarantees one row per
  `event_id`; Gold windows are idempotent/mergeable.
- **Late and out-of-order data**: event-time watermarks and a quarantine path
  make lateness visible; batch reconciliation quantifies streaming drift.
- **Poison records**: malformed and schema-changed rows never fail the stream;
  they are preserved in the per-topic Bronze DLQ and Kafka `dlq`, while
  Silver validation and late failures are preserved in the per-topic Silver
  quarantine tables and Kafka `dlq`.
- **Capacity and incident analysis**: server metrics and match events reconcile
  against each other (occupancy from match lifecycle, degraded incidents from
  snapshots), and gameplay metrics respond to server latency/loss.
- **Anti-cheat evaluation**: hidden labels live outside the event pipeline, so
  `gold.anti_cheat_flags` can be scored offline for precision/recall without
  contaminating production features. Step 10 implements this via
  `make evaluate-anti-cheat`: a Spark export job reads only production
  feature/flag rows, the host evaluates and tunes against `PlayerTruth`
  regenerated from the scenario config, and only aggregate metrics leave the
  evaluator. See
  [ADR 0003](adr/0003-anti-cheat-rule-evaluation-and-thresholds.md).
