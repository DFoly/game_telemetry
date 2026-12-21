# Synthetic telemetry generator

Current scope: build-order steps 1 and 2 only.

- Deterministic dimensions and hidden player attributes
- Clock, priority-queue scheduler, wall-clock/fast pacing
- Versioned session event contracts and deterministic event IDs
- Local JSONL file sink and Kafka sink
- Session generation: daily activity plans, login, heartbeats and logout
- Validation helpers and tests for invariants, CCU curves and retention

Match, gameplay, purchase, report, server-metric, cheater and delivery-noise
behaviour are later milestones.

## Files

| File | Purpose |
|---|---|
| `config.py` | Pydantic scenario config and YAML loading |
| `randomness.py` | Deterministic, entity-keyed NumPy streams |
| `contracts.py` | Event envelope, session event payloads, IDs, JSON validation |
| `entities.py` | Dimension and hidden-truth records |
| `dims.py` | Deterministic player, device, server and mode generation |
| `clock.py` | Scheduler, simulation clock and pacing |
| `noise.py` | Ingest delay policy (hook for later delivery noise) |
| `world.py` | Mutable world state and emit/suppress logic |
| `behavior.py` | Daily session planning and session lifecycle handlers |
| `sinks.py` | Hive-partitioned JSONL, Kafka and in-memory sinks |
| `runner.py` | Wires a scenario, world and sink together |
| `smoke.py` | Temporary-topic Kafka end-to-end smoke test |
| `validation.py` | Lifecycle invariants, CCU curve and retention checks |
| `producer.py` | CLI entry point |
| `scenarios/demo.yaml` | Default scenario |

## Run

```bash
# Unit and scenario checks
uv run pytest

# Write a 2-hour file dump to data/raw
uv run python -m generators simulate \
  --start 2026-01-09T00:00:00Z \
  --duration-hours 2 \
  --output-dir data/raw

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

# Kafka end-to-end smoke: create a temporary topic, produce, consume, validate, delete
uv run python -m generators smoke-kafka
```

`--speed 0` is as fast as possible. `--speed 1` is wall-clock speed; values above
1 accelerate. `--start now` is intended for live demos; historical runs should
use a fixed timestamp so their output is reproducible.

Use `uv run python -m generators simulate --help` for all override options.

## Output semantics

- Topics: only `session_events` in this milestone.
- Event types: `login`, `heartbeat`, `logout`.
- Kafka key: `player_id`.
- Kafka record timestamp: `ingest_time`.
- Every event carries `event_id`, `event_type`, `event_time`, `ingest_time`,
  `schema_version` and `producer_id`.
- IDs are UUIDv5 values derived from `producer_id`, topic and a natural key
  such as `<session_id>:heartbeat:<sequence>`.
- Warm-up is simulated but not published. Events are included only when their
  event time is at or after `start_time` and their ingest time is before the end
  of the run. Sessions can therefore span the start or end boundary, leaving
  heartbeats/logouts without a visible login or vice versa in a clipped window.
- File sink layout:
  `output_dir/topic=session_events/dt=YYYY-MM-DD/part-<run_id>.jsonl`.
  Files are appended; use a fresh output directory for a clean experiment.
- Hidden attributes (`true_skill`, `activity_tier`, `lifetime_days`) stay in
  `Dimensions.hidden_truth` and are never serialized to events. Email hashes are
  synthetic hashes; no real PII is generated.

## Validation helpers

`validation.py` contains:

- `validate_session_events(events, require_complete=False)`
- `ccu_by_local_hour(events, dims, timezone=..., region=..., step_minutes=10)`
- `retention_rates(events, dims, config, days=(1, 7, 30))`

The scenario tests cover complete session lifecycles, heartbeat cadence, a
local-evening CCU peak across a non-UTC timezone, and decaying D1/D7/D30
retention for new players.
