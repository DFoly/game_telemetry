# Synthetic telemetry generator

Current scope: build-order steps 1 through 6 complete.

- Deterministic dimensions and hidden player attributes
- Clock, priority-queue scheduler, wall-clock/fast pacing
- Versioned session, match, gameplay and server-metric event contracts with
  deterministic event IDs
- Local JSONL file sink and Kafka sink
- Session generation: daily activity plans, login, heartbeats and logout
- Matchmaking: region/mode queues, widening skill windows, balanced teams, queue
  timeouts, post-match requeueing and deferred logout while in a match
- Server assignment: reservations and occupancy, capacity checks, configured
  incidents (latency, packet loss, tick rate and capacity degradation)
- Periodic server metric snapshots derived from real match occupancy plus
  incident modifiers and seeded noise
- Gameplay: latent skill-driven combat pacing and outcomes, damage/kill/death,
  scoring and item use inside active matches, with match winners derived from
  gameplay
- Cheaters: hidden ground-truth aim and information cheater labels that drive
  observable accuracy, headshot, reaction-time and pre-aim anomalies
- Purchases: in-session purchases and delayed refunds with SKU pricing, plan and
  activity-segment weighting, payment methods and region currencies
- Reports: post-match player reports from opponents, with elevated targeting and
  elevated report rates for hidden cheaters
- Delivery noise: offline late flushes, at-least-once duplicate records with the
  same event ID, producer clock skew, malformed JSON and schema-changed records
- Validation helpers and tests for session, matchmaking, server, gameplay,
  cheater-separation, purchase, report and delivery-noise invariants
- Backfill tooling: Hive-partitioned dump validation and canonical replay to
  Kafka, plus an all-topic Kafka smoke test with strict and noisy modes

Movement is deliberately not simulated: there are no `position_sample` events,
coordinates or movement checks; cheating scope is aim and information advantages
only.

## Files

| File | Purpose |
|---|---|
| `config.py` | Pydantic scenario config for population, matchmaking, gameplay/cheaters, purchases/reports, delivery noise, servers and incidents |
| `randomness.py` | Deterministic, entity-keyed NumPy streams |
| `contracts.py` | Event envelopes, session/match/gameplay/purchase/report/server payloads, IDs and JSON validation |
| `entities.py` | Dimension and hidden-truth records (including cheater labels) |
| `dims.py` | Deterministic player, device, server, mode and cheater-truth generation |
| `clock.py` | Scheduler, simulation clock and pacing |
| `noise.py` | Deterministic ingest delay, late flush, duplicate, clock skew and wire-corruption policy |
| `world.py` | Mutable world state (sessions, queues, matches, servers) and emit/noise/suppress logic |
| `behavior.py` | Daily session planning and session lifecycle handlers |
| `matchmaking.py` | Queues, skill-window matching, team balancing, match lifecycle handlers |
| `gameplay.py` | Deterministic gameplay planner and skill/cheater combat model |
| `purchases.py` | In-session purchase and delayed refund scheduling |
| `reports.py` | Post-match player reports correlated with hidden cheater truth |
| `servers.py` | Server runtime capacity, selection, incidents and metric snapshots |
| `sinks.py` | Hive-partitioned JSONL, Kafka and in-memory sinks; raw replay support and wire values for malformed/schema-changed records |
| `runner.py` | Wires a scenario, world, session planning, server metrics and sink together |
| `backfill.py` | Hive dump reader/summary, full validation and canonical replay to Kafka |
| `smoke.py` | Temporary-topic all-topic Kafka smoke test (strict or noisy) |
| `validation.py` | Lifecycle invariants, CCU, retention, match, capacity, metrics, gameplay, purchase, report and noise checks |
| `producer.py` | CLI entry point |
| `scenarios/demo.yaml` | Default scenario |
| `scenarios/verify_step4.yaml` | Deterministic Step 4 backfill/recovery verification fixture |

## Run

Kafka topic auto-creation is disabled on the local broker. Create or reconcile
the six event topics and `dlq` before producing to Kafka:

```bash
make topics          # create/reconcile the six topics and dlq
make topics CHECK=1  # validate only
```

`smoke-kafka` creates and deletes its own temporary topics, so it does not
require `make topics`. `simulate --sink kafka` and `replay-dump` target the six
declared topics and do require it.

```bash
# Unit and scenario checks
uv run pytest

# Write a 2-hour file dump to data/raw
uv run python -m generators simulate \
  --start 2026-01-09T00:00:00Z \
  --duration-hours 2 \
  --output-dir data/raw

# Validate a Hive-partitioned file dump against a scenario config
uv run python -m generators validate-dump \
  --input-dir data/raw \
  --config generators/scenarios/demo.yaml

# Replay parseable records from a file dump to Kafka with original keys/timestamps
uv run python -m generators replay-dump \
  --input-dir data/raw \
  --config generators/scenarios/demo.yaml \
  --bootstrap-servers localhost:9094

# Produce to Kafka (all events as fast as possible)
uv run python -m generators simulate \
  --sink kafka \
  --bootstrap-servers localhost:9094 \
  --speed 0

# Live 1x demo from the current wall-clock time
uv run python -m generators simulate \
  --sink kafka \
  --start now \
  --duration-hours 0.25 \
  --speed 1

# Strict Kafka end-to-end smoke across all six topics
uv run python -m generators smoke-kafka

# Noisy smoke: also verify duplicates, late flushes, malformed JSON and schema changes
uv run python -m generators smoke-kafka --noise
```

`--speed 0` is as fast as possible. `--speed 1` is wall-clock speed; values above
1 accelerate. `--start now` is intended for live demos; historical runs should
use a fixed timestamp so their output is reproducible.

Use `uv run python -m generators simulate --help` for all override options.

## Matchmaking and servers

- Queues are separate per region and mode. Sessions only queue while idle; a
  fraction queue after a short delay, and matched players may requeue after a
  post-match break until the session is due to log out.
- The matchmaker ticks only while a queue has enough players. It starts with the
  longest-waiting player, widens the skill window with wait time, selects the
  closest-skill players, alternates them across two teams after sorting by
  hidden true skill, and waits if no server has room.
- Queued sessions that hit `max_queue_seconds` return to idle without matchmaking
  events for the timeout. Logging out while queued cancels the ticket.
- Logging out during a match is deferred: heartbeats continue and logout is
  emitted when the match ends.
- Each match reserves server slots at `match_found`, converts them to active
  occupancy at `match_started`, and releases them at `match_ended`. Server
  selection prefers non-degraded servers with enough effective capacity, then
  the least-loaded server, then `server_id`.
- Incidents are configured time windows that add latency/packet loss, reduce
  tick rate and/or reduce effective capacity. Existing matches stay assigned;
  new matches prefer healthy servers and metrics show the degradation.
- Server metric snapshots are emitted periodically per server from active match
  occupancy plus incident modifiers and small seeded noise.
- `matchmaking.enabled` and `server_metrics.enabled` can be set to `false` to run
  session-only scenarios (the unit-test helpers default to disabled).

## Gameplay, skill and cheaters

- Each player has hidden `true_skill` plus optional hidden cheater labels
  (`cheater_type`: `none`, `aim` or `info`, and `cheat_intensity`). Labels are
  deterministic from the seed and player ID and are never written to events.
- When `gameplay.enabled` is true, each match is pre-simulated at `match_started`
  into a deterministic script of `damage`, `kill`, `death`, `score` and
  `item_use` gameplay events with timestamps inside the match. Server latency and
  packet loss modestly affect accuracy and reaction time.
- Higher skill improves accuracy, headshot rate, reaction time and kill
  conversion. Aim cheaters get strong accuracy/headshot/reaction bonuses;
  information cheaters get elevated pre-aim awareness, faster reactions and
  survivability. Normal skilled players overlap with cheater distributions so
  detection needs rolling statistics rather than one extreme field.
- The match winner is derived from gameplay score (with team strength as a
  tie-breaker) and drives `match_ended.won`. With gameplay disabled, the
  previous random fallback winner is kept.
- `gameplay.enabled` and `cheaters.enabled` can be set to `false` independently;
  the unit-test helpers default both to disabled so session/match tests remain
  isolated.

## Purchases, reports and delivery noise

- Purchases are planned per active session using the player's public plan and
  hidden activity tier to weight purchase probability. SKU, amount, currency by
  region, payment method, plan and activity weighting are configurable under
  `purchases`. A fraction of purchases schedule a delayed refund carrying the
  same transaction ID and purchase details.
- Reports are scheduled after `match_ended`. Each reporter may report one
  opposing player; target selection and report probability are boosted for
  hidden cheaters, with separate reason weights for normal and cheater targets.
- Delivery noise is applied in `noise.py` and `World.emit_event`:
  `delivery.late_flush_*` delays ingest timestamps, `delivery.duplicate_*`
  publishes a second copy with the same event ID and wire value,
  `delivery.clock_skew_*` perturbs ingest timestamps, `malformed_probability`
  publishes invalid JSON, and `schema_change_probability` publishes JSON with a
  bumped schema version and an unexpected payload field.
- Noise is wire-level: `Record.event` remains the canonical parsed envelope for
  validation, while `Record.wire_value` is what sinks write and Kafka sends.
- `purchases.enabled`, `reports.enabled` and all `delivery.*_probability` values
  default to safe values; test helpers disable purchases/reports and noise, while
  the demo scenario enables low-rate noise.

## Backfill, replay and smoke checks

- `simulate --sink file` is the historical backfill path: deterministic,
  Hive-partitioned JSONL under `topic=<topic>/dt=YYYY-MM-DD/` into a bronze-like
  directory. Writing the same scenario and run ID to fresh output directories
  produces byte-identical files, including noisy wire values.
- `validate-dump` reads every JSONL line back, checks Hive layout/partition
  dates, producer/schema/window rules, duplicate identity and cross-topic
  invariants (sessions, matches, capacity, metrics, gameplay, purchases,
  reports). Malformed/schema-changed/duplicate records are accepted only when
  the scenario config enables the corresponding delivery noise.
- `replay-dump` replays every parseable record to Kafka using the canonical key
  derived from its topic/payload and the original `ingest_time` timestamp.
  Corrupt wire values are skipped and counted because they have no trustworthy
  key/timestamp.
- `smoke-kafka` creates temporary topics for all six event families, runs a
  short deterministic scenario, consumes every produced record and validates
  topic, key, producer, ingest timestamp and required event types. `--noise`
  additionally requires and checks duplicates, malformed JSON and
  schema-changed records.
- `--speed 0` runs as fast as possible, `--speed 1` follows wall-clock pacing
  after warm-up, and larger values accelerate. Warm-up is never published and
  events are clipped at the publish window even while pacing.

## Output semantics

- Topics: `session_events`, `match_events`, `gameplay_events`, `purchases`,
  `reports`, `server_metrics`.
- Event types:
  - `session_events`: `login`, `heartbeat`, `logout`
  - `match_events`: `queue_joined`, `match_found`, `match_started`, `match_ended`
  - `gameplay_events`: `damage`, `kill`, `death`, `score`, `item_use`
  - `purchases`: `purchase`, `refund`
  - `reports`: `player_report`
  - `server_metrics`: `snapshot`
- Kafka keys: `player_id` for session, match lifecycle, gameplay and purchase
  events; `reporter_id` for reports; `server_id` for server metric snapshots.
- Kafka record timestamp: `ingest_time`.
- Every event carries `event_id`, `event_type`, `event_time`, `ingest_time`,
  `schema_version` and `producer_id`.
- IDs are UUIDv5 values derived from `producer_id`, topic and a natural key such
  as `<session_id>:heartbeat:<sequence>`,
  `<match_id>:<player_id>:match_found`, or `<server_id>:<timestamp>`.
- Warm-up is simulated but not published. Events are included only when their
  event time is at or after `start_time` and their ingest time is before the end
  of the run. Sessions and matches can therefore span the start or end boundary,
  leaving partial lifecycles in a clipped window.
- File sink layout:
  `output_dir/topic=<topic>/dt=YYYY-MM-DD/part-<run_id>.jsonl`.
  Files are appended; use a fresh output directory for a clean experiment.
- Hidden attributes (`true_skill`, `activity_tier`, `lifetime_days`,
  `cheater_type`, `cheat_intensity`) stay in `Dimensions.hidden_truth` and are
  never serialized to events. Hidden skill drives matching, team balance and
  gameplay; cheater labels drive only gameplay behaviour. Email hashes are
  synthetic hashes; no real PII is generated.
- Gameplay events contain no positions or coordinates.

## Validation helpers

`validation.py` contains:

- `validate_session_events(events, require_complete=False)`
- `ccu_by_local_hour(events, dims, timezone=..., region=..., step_minutes=10)`
- `retention_rates(events, dims, config, days=(1, 7, 30))`
- `validate_match_events(events, dims=None, require_complete=False)` — lifecycle
  order, one match per ticket, equal team sizes, consistent server/region, and
  no overlapping matches or queueing during a match
- `validate_server_metrics(events, dims=None)` — snapshot ordering, ranges,
  server identity/capacity and occupancy consistency
- `validate_server_capacity(events, dims)` — reserved plus active slots never
  exceed capacity
- `validate_server_occupancy(match_events, metric_events, start=..., end=...)` —
  metric `player_count`/`active_matches` match occupancy rebuilt from match
  lifecycle events
- `queue_time_summary(events)` — count, p50, p95 and max `queue_time_ms`
- `validate_gameplay_events(events, match_events, dims=None, config=None,
  require_complete=False)` — match/player linking, timestamps inside match
  bounds, teammate/self targets, paired damage/kill/death consistency,
  configured weapons/items, monotonic score and winner score agreement
- `gameplay_player_features(events)` — per-player accuracy, headshot rate,
  pre-aim rate, mean reaction time, kills and deaths for cheater evaluation
- `validate_purchase_events(events, session_events=None, dims=None, config=None,
  require_complete=False)` — session-window timing, SKU/price/currency checks,
  transaction uniqueness and refund linkage
- `validate_report_events(events, match_events, dims=None, config=None,
  require_complete=False)` — reporter/target match membership, opposing teams,
  post-match timing, match metadata and configured reasons
- `validate_delivery_noise(records, config=None)` — wire-level parse checks for
  normal/duplicate records, malformed JSON, schema-changed records, and
  duplicate event-ID/value consistency
- `delivery_noise_summary(records, config=None)` — counts normal, duplicate,
  malformed, schema-changed and late records
- `validate_backfill_dump(dump_or_path, config=None, dims=None)` — validates a
  Hive dump's layout, partitions, noise allowances, duplicate identity and all
  topic invariants
- `read_backfill_dump(path, config=None)` and `backfill_summary(dump)` — read a
  dump, classify normal/malformed/schema-changed lines and summarise it
- `replay_backfill_dump(dump_or_path, sink, config=None)` — replay parseable
  records with original key and ingest timestamp
- Existing validators accept `allow_duplicates=True` for at-least-once delivery
  checks; partial-window match checks also tolerate clipped or corrupted roster
  events when `require_complete=False`.

The scenario tests cover complete session lifecycles, heartbeat cadence, a
local-evening CCU peak across a non-UTC timezone, decaying D1/D7/D30 retention
for new players, the full match lifecycle and team balance, queued logout and
queue timeout cleanup, server occupancy/capacity invariants, incident-degraded
metrics and healthy-server preference, capacity-factor limits on new matches,
gameplay contracts and match lifecycle consistency, skill-driven accuracy and
kill separation, aim/information cheater telemetry separation, hidden-truth and
geometry non-leakage, purchase/refund linkage and reports targeting cheaters
more often, all delivery-noise categories and wire persistence, all-topic
validation, Hive backfill read-back and byte-for-byte reproducibility, canonical
dump replay, unexpected-noise detection, strict/noisy Kafka smoke message
validation, Kafka ingest timestamps and duplicate identity, accelerated/live
pacing parity, and dump validation through the CLI.
