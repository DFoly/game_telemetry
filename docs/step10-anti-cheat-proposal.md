# Step 10 Proposal: Evaluate Anti-Cheat Rules Against Hidden Truth

Status: **Accepted (2027-01-01)**

Date: 2027-01-01

## Concise description

Step 10 scores the production `gold.anti_cheat_flags` rules against the hidden
`PlayerTruth` labels, reports precision/recall by `cheater_type` (`aim`,
`info`, and `none`), and tunes the rule thresholds. Hidden truth stays in a
host-side evaluation process; only aggregate confusion metrics and threshold
recommendations leave the evaluator.

## 1. Goals and non-goals

Goals:

1. Evaluate existing `gold.anti_cheat_flags` rows against deterministic hidden
   `PlayerTruth`.
2. Compute player-level (primary) and window-level (secondary) confusion
   metrics, including type-specific `aim` and `info` detectors and the
   independent `reported` signal.
3. Run a deterministic threshold grid search and record the selected values,
   evidence, and caveats in an ADR.
4. Add deterministic tests and a reproducible `make evaluate-anti-cheat` CLI.

Non-goals:

- New Gold tables such as `gold.cheater_features_daily` or
  `gold.combat_balance_daily`.
- New rule features, z-score/ML models, or separate aim/info reaction
  thresholds.
- Airflow scheduling, Postgres/Grafana changes, or resetting existing local
  data.
- Persisting hidden truth in MinIO, Delta, Postgres, Kafka, or logs.

## 2. Hidden-truth boundary and data flow

```text
scenario config ──► generate_dimensions(config).hidden_truth (host only)
                              │
                              ▼
gold.anti_cheat_flags ──► Spark export job ──► feature/flag rows only
                                                      │
                                                      ▼
                                        host evaluation + tuning
                                        └──► aggregate metrics only
```

- `spark/verification/export_anti_cheat_features.py` reads
  `s3a://gold/anti_cheat_flags` (configurable `--gold-root`), rejects
  forbidden truth columns, validates the Gold schema, and prints only
  production feature/flag rows.
- `scripts/evaluate_anti_cheat.py` generates hidden truth from the scenario
  config in the host process, joins rows by `player_id`, recomputes candidate
  flags with the shared `evaluate_anti_cheat_rules` function, and emits
  aggregate metrics.
- `spark/anti_cheat_evaluation.py` holds the pure evaluation and tuning logic.

## 3. Metrics and tuning

Primary evaluation aggregates windows per player with OR semantics across
windows and includes every truth player in the population (players with no
feature rows predict unflagged). Secondary window-level metrics show activity
weighting. Reported metrics cover `flagged`, behavioral flags excluding
`reported`, `flag_aim` vs truth `aim`, `flag_info` vs truth `info`,
`flag_reported`, per-truth-type rates, and per-rule firing counts.

Tuning evaluates the existing rule structure over a deterministic grid:

- `min_damage_events`: 3, 5, 8, 10
- `aim_accuracy`: 0.35, 0.40, 0.45, 0.50, 0.55, 0.60
- `aim_headshot_rate`: 0.20, 0.25, 0.30, 0.35, 0.40, 0.45
- `reaction_time_ms`: 200, 250, 300, 350, 400
- `info_pre_aim_ratio`: 0.25, 0.30, 0.35, 0.40, 0.45, 0.50
- `min_reports`: 1, 2, 3, 4

The primary objective is mean F1 across the `aim` and `info` detectors, with
tie-breaks on overall `flagged` F1, `flagged` precision, type-specific
precision, then deterministic candidate order. The default evaluation uses
the deterministic `verify_step5.yaml` fixture and supports other scenarios via
`--scenario`; the ADR documents the small-sample caveat.

Outcome: on the fixture, tuned defaults (`min_damage_events=8`,
`aim_accuracy=0.45`, `aim_headshot_rate=0.45`, `info_pre_aim_ratio=0.40`,
`min_reports=3`, `reaction_time_ms=350` retained) improved player-level
`flagged` F1 from 0.529 to 0.643 while cutting false positives from 10 to 4.
The grid picked `reaction_time_ms=200` only by tie-break (the reaction rule
never fired on the fixture), so the baseline 350 ms was retained. Full results
are in ADR 0003.

## 4. Verification and files

New files:

- `spark/anti_cheat_evaluation.py`
- `spark/verification/export_anti_cheat_features.py`
- `spark/verification/run_anti_cheat_export.py`
- `scripts/evaluate_anti_cheat.py`
- `spark/tests/test_anti_cheat_evaluation.py`
- `generators/tests/test_evaluate_anti_cheat.py`
- `docs/adr/0003-anti-cheat-rule-evaluation-and-thresholds.md`

Updated files:

- `spark/streaming/gold_model.py` (tuned defaults, if selected)
- `spark/tests/test_gold.py` (threshold boundary updates)
- `docs/gold-metrics.md`, `docs/design_to_do.md`, `Makefile`

Commands:

```bash
make up-core                 # rebuild Spark image with the export job
make evaluate-anti-cheat
make evaluate-anti-cheat TUNE=1
```
