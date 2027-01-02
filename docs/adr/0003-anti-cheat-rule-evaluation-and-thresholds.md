# 0003: Anti-Cheat Rule Evaluation and Tuned Thresholds

## Status
Accepted (2027-01-01)

## Context

`gold.anti_cheat_flags` contains per-player, per-hour combat and report
features plus rule flags produced by `evaluate_anti_cheat_rules`. Step 7 chose
baseline thresholds without measuring them against the generator's hidden
`PlayerTruth` labels (`cheater_type` = `none`, `aim`, or `info`).

The production pipeline must never join hidden truth. Step 10 therefore adds
an offline evaluation path: a Spark job exports only production feature/flag
rows from `gold.anti_cheat_flags`, while the host evaluator regenerates hidden
truth from the deterministic scenario config and computes aggregate metrics.
Only aggregate confusion counts and threshold recommendations are emitted.

The deterministic `verify_step5.yaml` fixture has 80 players (11 `aim`,
4 `info`, 65 `none`), of which 42 have at least one anti-cheat feature window
(54 windows total). This is a small sample intended for reproducible
verification, not production statistical confidence.

## Decision

### Evaluation methodology

- **Primary granularity: player-level.** Windows are OR-aggregated per player
  (`flag_aim`, `flag_info`, `flag_reported`, `flagged`). Every truth player is
  in the population; players with no feature rows predict unflagged.
- **Secondary granularity: window-level.** Each player-hour row is scored
  against that player's static truth label to expose activity weighting.
- **Metrics:** TP/FP/FN/TN, precision, recall, F1, and false-positive rate for:
  - `flagged` vs. `is_cheater` (`cheater_type != none`);
  - `behavioral` (`flag_aim OR flag_info`, excluding reports) vs. `is_cheater`;
  - `flag_aim` vs. truth `aim`;
  - `flag_info` vs. truth `info`;
  - `flag_reported` vs. `is_cheater`.
- Per-truth-type detection counts and per-rule firing counts are reported.
- **Tuning objective:** maximize mean F1 of the `flag_aim`/truth-`aim` and
  `flag_info`/truth-`info` detectors; tie-break on overall `flagged` F1,
  `flagged` precision, type-specific precision, then deterministic candidate
  order. The grid evaluates the existing rule structure only (no new features
  or separate reaction thresholds).

### Baseline vs. tuned thresholds

Tuning evaluated 17,280 grid candidates on the Step 5 fixture. The grid's best
candidate selected `reaction_time_ms = 200`, but no fixture window had
`mean_reaction_ms <= 400` and the reaction rules fired zero times at every
grid value (200–400). The 200 ms value was only a deterministic tie-break;
we retained the baseline `350 ms` rather than tightening a rule with no
supporting observations.

| Parameter | Baseline | Tuned / adopted |
| --- | ---: | ---: |
| `min_damage_events` | 5 | 8 |
| `aim_accuracy` | 0.45 | 0.45 |
| `aim_headshot_rate` | 0.30 | 0.45 |
| `reaction_time_ms` | 350 | 350 (retained) |
| `info_pre_aim_ratio` | 0.35 | 0.40 |
| `min_reports` | 2 | 3 |

Default `AntiCheatThresholds` values in `spark/streaming/gold_model.py` now
match the adopted thresholds. All remain overridable via CLI/env flags.

### Results on the deterministic fixture

#### Player-level (primary)

| Signal | Metric | Baseline | Adopted |
| --- | --- | ---: | ---: |
| `flagged` (all signals) | TP / FP / FN / TN | 9 / 10 / 6 / 55 | 9 / 4 / 6 / 61 |
| `flagged` | precision / recall / F1 | 0.474 / 0.600 / 0.529 | 0.692 / 0.600 / 0.643 |
| `behavioral` (no reports) | TP / FP / FN / TN | 8 / 8 / 7 / 57 | 7 / 4 / 8 / 61 |
| `behavioral` | precision / recall / F1 | 0.500 / 0.533 / 0.516 | 0.636 / 0.467 / 0.538 |
| `flag_aim` vs truth `aim` | TP / FP / FN / TN | 6 / 9 / 5 / 60 | 5 / 4 / 6 / 65 |
| `flag_aim` | precision / recall / F1 | 0.400 / 0.545 / 0.462 | 0.556 / 0.455 / 0.500 |
| `flag_info` vs truth `info` | TP / FP / FN / TN | 2 / 2 / 2 / 74 | 2 / 0 / 2 / 76 |
| `flag_info` | precision / recall / F1 | 0.500 / 0.500 / 0.500 | 1.000 / 0.500 / 0.667 |
| `flag_reported` vs cheaters | TP / FP / FN / TN | 9 / 3 / 6 / 62 | 8 / 0 / 7 / 65 |
| `flag_reported` | precision / recall / F1 | 0.750 / 0.600 / 0.667 | 1.000 / 0.533 / 0.696 |

By truth type (player-level):

| Truth type | Players | Flagged baseline | Flagged adopted | `flag_aim` baseline -> adopted | `flag_info` baseline -> adopted |
| --- | ---: | ---: | ---: | ---: | ---: |
| `aim` | 11 | 7 (63.6%) | 7 (63.6%) | 6 -> 5 | 1 -> 0 |
| `info` | 4 | 2 (50.0%) | 2 (50.0%) | 1 -> 0 | 2 -> 2 |
| `none` | 65 | 10 (15.4% FPR) | 4 (6.2% FPR) | 8 -> 4 | 1 -> 0 |

The adopted thresholds trade a small amount of behavioral recall for fewer
false positives: overall flagged precision rises from 0.474 to 0.692 at the
same 0.600 recall, and type-specific F1 improves for both `aim` and `info`.
Community reports (`min_reports=3`) become high-precision but recall `0.533`.

#### Window-level (secondary diagnostic)

| Signal | Precision baseline -> adopted | Recall baseline -> adopted | F1 baseline -> adopted |
| --- | ---: | ---: | ---: |
| `flagged` | 0.542 -> 0.714 | 0.929 -> 0.714 | 0.684 -> 0.714 |
| `behavioral` | 0.579 -> 0.636 | 0.786 -> 0.500 | 0.667 -> 0.560 |
| `flag_aim` | 0.500 -> 0.556 | 0.818 -> 0.455 | 0.621 -> 0.500 |
| `flag_info` | 0.500 -> 1.000 | 0.667 -> 0.667 | 0.571 -> 0.800 |

Window-level recall is higher than player-level recall under the baseline
because active cheaters contribute several flagged windows; the adopted
thresholds reduce both false positives and duplicate-window recall.

## Alternatives considered

- **Window-level primary metrics:** simpler, but high-activity players
  dominate and static truth is per player. Kept as a secondary diagnostic.
- **Persist hidden truth in an evaluation table:** convenient for SQL joins,
  but increases leakage and access-control risk. Host-side truth generation
  from the deterministic scenario config avoids duplicating truth in storage.
- **Z-scores or ML models:** more powerful but out of scope for Step 10 and
  harder to explain/tune with this fixture. Rule thresholds stay transparent.
- **Separate aim/info reaction thresholds:** could improve type attribution,
  but changes the rule contract and `AntiCheatThresholds`; deferred.

## Consequences

- Future `gold.anti_cheat_flags` writes use the adopted thresholds. Existing
  local Gold rows were not reset and retain their previous flags until rebuilt
  or replayed; this was intentional to preserve user data.
- `make evaluate-anti-cheat TUNE=1` reproduces the grid and ranking. The
  fixture is small (only 4 truth `info` players), so thresholds should be
  revalidated on a larger scenario via `--scenario` before production use.
- 38 of 80 truth players had no feature windows and count as unflagged; recall
  includes cheaters with no observable combat windows.
- Hidden truth columns remain absent from Gold/serving tables and evaluation
  reports contain only aggregate metrics.
- Verification: `spark/tests/test_anti_cheat_evaluation.py`,
  `generators/tests/test_evaluate_anti_cheat.py`, updated threshold tests, and
  `make evaluate-anti-cheat` against the local fixture with 54 exported rows
  and 0 baseline stored-flag mismatches before the default change.
