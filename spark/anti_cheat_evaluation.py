"""Offline anti-cheat rule evaluation against hidden PlayerTruth labels.

The production Gold pipeline never joins hidden truth. This module is a pure
evaluation layer: callers supply feature rows exported from
``gold.anti_cheat_flags`` and a player-to-``cheater_type`` mapping generated
from the scenario's hidden ``PlayerTruth``. Results contain only aggregate
confusion metrics and threshold recommendations.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from itertools import product
from typing import Any

from spark.gold_metrics import evaluate_anti_cheat_rules
from spark.streaming.gold_model import AntiCheatThresholds

TRUTH_AIM = "aim"
TRUTH_INFO = "info"
TRUTH_NONE = "none"
TRUTH_TYPES = (TRUTH_AIM, TRUTH_INFO, TRUTH_NONE)

RULE_REASON_ORDER = (
    "aim:accuracy",
    "aim:headshot",
    "aim:reaction",
    "info:pre_aim",
    "info:reaction",
    "reported",
)

# Columns exported from gold.anti_cheat_flags for evaluation. These are
# production columns only; hidden truth must never be added here.
ANTI_CHEAT_EVALUATION_COLUMNS = (
    "window_start",
    "window_end",
    "player_id",
    "damage_events",
    "accuracy",
    "headshot_rate",
    "mean_reaction_ms",
    "pre_aim_ratio",
    "reports_received",
    "flag_aim",
    "flag_info",
    "flag_reported",
    "flagged",
    "flag_reasons",
)

def _iso_timestamp(value: Any) -> str:
    if hasattr(value, "isoformat"):
        return str(value.isoformat())
    return str(value)


@dataclass(frozen=True, slots=True)
class AntiCheatFeatureRow:
    """One production anti-cheat feature window exported for evaluation."""

    player_id: str
    window_start: str
    damage_events: int
    accuracy: float
    headshot_rate: float
    mean_reaction_ms: float | None
    pre_aim_ratio: float
    reports_received: int
    flag_aim: bool
    flag_info: bool
    flag_reported: bool
    flagged: bool

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> AntiCheatFeatureRow:
        try:
            mean_reaction = raw["mean_reaction_ms"]
            return cls(
                player_id=str(raw["player_id"]),
                window_start=_iso_timestamp(raw["window_start"]),
                damage_events=int(raw["damage_events"]),
                accuracy=float(raw["accuracy"]),
                headshot_rate=float(raw["headshot_rate"]),
                mean_reaction_ms=(
                    None if mean_reaction is None else float(mean_reaction)
                ),
                pre_aim_ratio=float(raw["pre_aim_ratio"]),
                reports_received=int(raw["reports_received"]),
                flag_aim=bool(raw["flag_aim"]),
                flag_info=bool(raw["flag_info"]),
                flag_reported=bool(raw["flag_reported"]),
                flagged=bool(raw["flagged"]),
            )
        except KeyError as exc:
            raise ValueError(
                f"anti-cheat feature row is missing field {exc.args[0]!r}"
            ) from exc


@dataclass(frozen=True, slots=True)
class RuleOutcome:
    """Recomputed rule flags and reasons for one feature window."""

    flag_aim: bool
    flag_info: bool
    flag_reported: bool
    flagged: bool
    flag_reasons: tuple[str, ...]

    @property
    def behavioral(self) -> bool:
        return self.flag_aim or self.flag_info


@dataclass(frozen=True, slots=True)
class PlayerPrediction:
    """Flags OR-aggregated across all windows for one player."""

    flag_aim: bool = False
    flag_info: bool = False
    flag_reported: bool = False
    flagged: bool = False

    @property
    def behavioral(self) -> bool:
        return self.flag_aim or self.flag_info

    @classmethod
    def from_outcome(cls, outcome: RuleOutcome) -> PlayerPrediction:
        return cls(
            flag_aim=outcome.flag_aim,
            flag_info=outcome.flag_info,
            flag_reported=outcome.flag_reported,
            flagged=outcome.flagged,
        )

    def merge(self, outcome: RuleOutcome) -> PlayerPrediction:
        return PlayerPrediction(
            flag_aim=self.flag_aim or outcome.flag_aim,
            flag_info=self.flag_info or outcome.flag_info,
            flag_reported=self.flag_reported or outcome.flag_reported,
            flagged=self.flagged or outcome.flagged,
        )


@dataclass(frozen=True, slots=True)
class ConfusionMatrix:
    """Binary confusion counts and derived precision/recall/F1 metrics."""

    true_positive: int
    false_positive: int
    false_negative: int
    true_negative: int

    @classmethod
    def from_pairs(
        cls, pairs: Iterable[tuple[bool, bool]]
    ) -> ConfusionMatrix:
        tp = fp = fn = tn = 0
        for predicted, actual in pairs:
            if predicted and actual:
                tp += 1
            elif predicted:
                fp += 1
            elif actual:
                fn += 1
            else:
                tn += 1
        return cls(tp, fp, fn, tn)

    @classmethod
    def from_sets(
        cls,
        predicted: set[str],
        actual: set[str],
        population: set[str],
    ) -> ConfusionMatrix:
        return cls(
            true_positive=len(predicted & actual),
            false_positive=len(predicted - actual),
            false_negative=len(actual - predicted),
            true_negative=len(population - predicted - actual),
        )

    @property
    def actual_positive(self) -> int:
        return self.true_positive + self.false_negative

    @property
    def predicted_positive(self) -> int:
        return self.true_positive + self.false_positive

    @property
    def actual_negative(self) -> int:
        return self.false_positive + self.true_negative

    @property
    def precision(self) -> float | None:
        denominator = self.predicted_positive
        if denominator == 0:
            return None
        return self.true_positive / denominator

    @property
    def recall(self) -> float | None:
        denominator = self.actual_positive
        if denominator == 0:
            return None
        return self.true_positive / denominator

    @property
    def false_positive_rate(self) -> float | None:
        denominator = self.actual_negative
        if denominator == 0:
            return None
        return self.false_positive / denominator

    @property
    def f1(self) -> float | None:
        precision = self.precision
        recall = self.recall
        if precision is None or recall is None:
            return None
        if precision + recall == 0.0:
            return 0.0
        return 2 * precision * recall / (precision + recall)

    def as_dict(self) -> dict[str, Any]:
        return {
            "true_positive": self.true_positive,
            "false_positive": self.false_positive,
            "false_negative": self.false_negative,
            "true_negative": self.true_negative,
            "precision": self.precision,
            "recall": self.recall,
            "f1": self.f1,
            "false_positive_rate": self.false_positive_rate,
            "support": self.actual_positive,
            "predicted_positive": self.predicted_positive,
        }


@dataclass(frozen=True, slots=True)
class TuningGrid:
    """Deterministic threshold candidate grid for anti-cheat tuning."""

    min_damage_events: tuple[int, ...] = (3, 5, 8, 10)
    aim_accuracy: tuple[float, ...] = (0.35, 0.40, 0.45, 0.50, 0.55, 0.60)
    aim_headshot_rate: tuple[float, ...] = (
        0.20,
        0.25,
        0.30,
        0.35,
        0.40,
        0.45,
    )
    reaction_time_ms: tuple[float, ...] = (200.0, 250.0, 300.0, 350.0, 400.0)
    info_pre_aim_ratio: tuple[float, ...] = (
        0.25,
        0.30,
        0.35,
        0.40,
        0.45,
        0.50,
    )
    min_reports: tuple[int, ...] = (1, 2, 3, 4)

    def candidates(self) -> Iterable[AntiCheatThresholds]:
        for values in product(
            self.min_damage_events,
            self.aim_accuracy,
            self.aim_headshot_rate,
            self.reaction_time_ms,
            self.info_pre_aim_ratio,
            self.min_reports,
        ):
            yield AntiCheatThresholds(
                min_damage_events=values[0],
                aim_accuracy=values[1],
                aim_headshot_rate=values[2],
                reaction_time_ms=values[3],
                info_pre_aim_ratio=values[4],
                min_reports=values[5],
            )

    @property
    def size(self) -> int:
        return (
            len(self.min_damage_events)
            * len(self.aim_accuracy)
            * len(self.aim_headshot_rate)
            * len(self.reaction_time_ms)
            * len(self.info_pre_aim_ratio)
            * len(self.min_reports)
        )

    def as_dict(self) -> dict[str, list[int | float]]:
        return {
            "min_damage_events": list(self.min_damage_events),
            "aim_accuracy": list(self.aim_accuracy),
            "aim_headshot_rate": list(self.aim_headshot_rate),
            "reaction_time_ms": list(self.reaction_time_ms),
            "info_pre_aim_ratio": list(self.info_pre_aim_ratio),
            "min_reports": list(self.min_reports),
        }


DEFAULT_TUNING_GRID = TuningGrid()


def thresholds_to_dict(thresholds: AntiCheatThresholds) -> dict[str, int | float]:
    """Serialize thresholds with stable keys for reports and ADRs."""

    return {
        "min_damage_events": thresholds.min_damage_events,
        "aim_accuracy": thresholds.aim_accuracy,
        "aim_headshot_rate": thresholds.aim_headshot_rate,
        "reaction_time_ms": thresholds.reaction_time_ms,
        "info_pre_aim_ratio": thresholds.info_pre_aim_ratio,
        "min_reports": thresholds.min_reports,
    }


def evaluate_row(
    row: AntiCheatFeatureRow, thresholds: AntiCheatThresholds
) -> RuleOutcome:
    """Recompute rule flags from features using production rule semantics."""

    flag_aim, flag_info, flag_reported, flagged, reasons = (
        evaluate_anti_cheat_rules(
            damage_events=row.damage_events,
            accuracy=row.accuracy,
            headshot_rate=row.headshot_rate,
            mean_reaction_ms=row.mean_reaction_ms,
            pre_aim_ratio=row.pre_aim_ratio,
            reports_received=row.reports_received,
            thresholds=thresholds,
        )
    )
    return RuleOutcome(
        flag_aim=flag_aim,
        flag_info=flag_info,
        flag_reported=flag_reported,
        flagged=flagged,
        flag_reasons=tuple(reasons),
    )


def _validate_truth_types(truth_types: Mapping[str, str]) -> None:
    unknown = sorted(set(truth_types.values()) - set(TRUTH_TYPES))
    if unknown:
        raise ValueError(
            "unsupported cheater_type values in truth: "
            f"{unknown}; expected one of {list(TRUTH_TYPES)}"
        )


def _validate_row_players(
    rows: Sequence[AntiCheatFeatureRow],
    truth_types: Mapping[str, str],
) -> None:
    unknown = sorted(
        {row.player_id for row in rows} - set(truth_types)
    )
    if unknown:
        raise ValueError(
            "anti-cheat feature rows contain players missing from hidden "
            f"truth: {unknown[:10]}"
        )


def aggregate_player_predictions(
    rows: Sequence[AntiCheatFeatureRow],
    truth_types: Mapping[str, str],
    thresholds: AntiCheatThresholds,
) -> tuple[dict[str, PlayerPrediction], int]:
    """OR-aggregate recomputed flags across windows for every truth player.

    Returns the predictions keyed by truth player and the count of rows whose
    stored flags disagree with the recomputed flags.
    """

    _validate_truth_types(truth_types)
    _validate_row_players(rows, truth_types)
    predictions = {
        player_id: PlayerPrediction() for player_id in truth_types
    }
    stored_mismatches = 0
    for row in rows:
        outcome = evaluate_row(row, thresholds)
        predictions[row.player_id] = predictions[row.player_id].merge(outcome)
        if (
            row.flag_aim != outcome.flag_aim
            or row.flag_info != outcome.flag_info
            or row.flag_reported != outcome.flag_reported
            or row.flagged != outcome.flagged
        ):
            stored_mismatches += 1
    return predictions, stored_mismatches


def _player_confusion(
    predictions: Mapping[str, PlayerPrediction],
    attribute: str,
    actual: set[str],
    population: set[str],
) -> ConfusionMatrix:
    predicted = {
        player_id
        for player_id, prediction in predictions.items()
        if getattr(prediction, attribute)
    }
    return ConfusionMatrix.from_sets(predicted, actual, population)


def _window_confusion(
    rows: Sequence[AntiCheatFeatureRow],
    truth_types: Mapping[str, str],
    thresholds: AntiCheatThresholds,
    attribute: str,
    actual_types: set[str],
) -> ConfusionMatrix:
    pairs: list[tuple[bool, bool]] = []
    for row in rows:
        outcome = evaluate_row(row, thresholds)
        pairs.append(
            (
                bool(getattr(outcome, attribute)),
                truth_types[row.player_id] in actual_types,
            )
        )
    return ConfusionMatrix.from_pairs(pairs)


def evaluate_anti_cheat(
    rows: Sequence[AntiCheatFeatureRow],
    truth_types: Mapping[str, str],
    thresholds: AntiCheatThresholds | None = None,
) -> dict[str, Any]:
    """Evaluate anti-cheat rules by player and window against hidden truth."""

    thresholds = thresholds or AntiCheatThresholds()
    _validate_truth_types(truth_types)
    _validate_row_players(rows, truth_types)
    predictions, stored_mismatches = aggregate_player_predictions(
        rows, truth_types, thresholds
    )
    population = set(truth_types)
    truth_aim = {
        player_id
        for player_id, label in truth_types.items()
        if label == TRUTH_AIM
    }
    truth_info = {
        player_id
        for player_id, label in truth_types.items()
        if label == TRUTH_INFO
    }
    truth_cheaters = truth_aim | truth_info
    observed = {row.player_id for row in rows}

    player_level = {
        "flagged": _player_confusion(
            predictions, "flagged", truth_cheaters, population
        ).as_dict(),
        "behavioral": _player_confusion(
            predictions, "behavioral", truth_cheaters, population
        ).as_dict(),
        "flag_aim": _player_confusion(
            predictions, "flag_aim", truth_aim, population
        ).as_dict(),
        "flag_info": _player_confusion(
            predictions, "flag_info", truth_info, population
        ).as_dict(),
        "flag_reported": _player_confusion(
            predictions, "flag_reported", truth_cheaters, population
        ).as_dict(),
    }

    by_truth_type: dict[str, dict[str, Any]] = {}
    for label in (TRUTH_AIM, TRUTH_INFO, TRUTH_NONE):
        players = sorted(
            player_id
            for player_id, value in truth_types.items()
            if value == label
        )
        count = len(players)
        signal_counts = {
            attribute: sum(
                1
                for player_id in players
                if getattr(predictions[player_id], attribute)
            )
            for attribute in (
                "flagged",
                "behavioral",
                "flag_aim",
                "flag_info",
                "flag_reported",
            )
        }
        by_truth_type[label] = {
            "players": count,
            "predicted_counts": signal_counts,
            "rates": {
                attribute: (
                    None if count == 0 else value / count
                )
                for attribute, value in signal_counts.items()
            },
        }

    rule_counts = {
        reason: {
            "total": 0,
            TRUTH_AIM: 0,
            TRUTH_INFO: 0,
            TRUTH_NONE: 0,
        }
        for reason in RULE_REASON_ORDER
    }
    for row in rows:
        outcome = evaluate_row(row, thresholds)
        truth_type = truth_types[row.player_id]
        for reason in outcome.flag_reasons:
            entry = rule_counts.setdefault(
                reason,
                {
                    "total": 0,
                    TRUTH_AIM: 0,
                    TRUTH_INFO: 0,
                    TRUTH_NONE: 0,
                },
            )
            entry["total"] += 1
            entry[truth_type] += 1

    window_level = {
        "rows": len(rows),
        "flagged": _window_confusion(
            rows, truth_types, thresholds, "flagged", {TRUTH_AIM, TRUTH_INFO}
        ).as_dict(),
        "behavioral": _window_confusion(
            rows, truth_types, thresholds, "behavioral", {TRUTH_AIM, TRUTH_INFO}
        ).as_dict(),
        "flag_aim": _window_confusion(
            rows, truth_types, thresholds, "flag_aim", {TRUTH_AIM}
        ).as_dict(),
        "flag_info": _window_confusion(
            rows, truth_types, thresholds, "flag_info", {TRUTH_INFO}
        ).as_dict(),
        "flag_reported": _window_confusion(
            rows, truth_types, thresholds, "flag_reported", {TRUTH_AIM, TRUTH_INFO}
        ).as_dict(),
    }

    predicted_counts = {
        attribute: sum(
            1 for prediction in predictions.values() if getattr(prediction, attribute)
        )
        for attribute in (
            "flagged",
            "behavioral",
            "flag_aim",
            "flag_info",
            "flag_reported",
        )
    }
    return {
        "thresholds": thresholds_to_dict(thresholds),
        "players": {
            "truth_total": len(population),
            "observed": len(observed),
            "unobserved": len(population - observed),
            "truth_counts": {
                TRUTH_AIM: len(truth_aim),
                TRUTH_INFO: len(truth_info),
                TRUTH_NONE: len(population - truth_cheaters),
            },
            "predicted_counts": predicted_counts,
        },
        "stored_flags_match": stored_mismatches == 0,
        "stored_flag_mismatches": stored_mismatches,
        "player_level": player_level,
        "by_truth_type": by_truth_type,
        "rule_counts": rule_counts,
        "window_level": window_level,
    }


def _f1_value(confusion: ConfusionMatrix) -> float:
    return confusion.f1 if confusion.f1 is not None else 0.0


def _precision_value(confusion: ConfusionMatrix) -> float:
    return confusion.precision if confusion.precision is not None else 0.0


def _candidate_metrics(
    rows: Sequence[AntiCheatFeatureRow],
    thresholds: AntiCheatThresholds,
    population: set[str],
    truth_aim: set[str],
    truth_info: set[str],
    truth_cheaters: set[str],
) -> dict[str, Any]:
    aim_pred: set[str] = set()
    info_pred: set[str] = set()
    reported_pred: set[str] = set()
    flagged_pred: set[str] = set()
    for row in rows:
        outcome = evaluate_row(row, thresholds)
        if outcome.flag_aim:
            aim_pred.add(row.player_id)
        if outcome.flag_info:
            info_pred.add(row.player_id)
        if outcome.flag_reported:
            reported_pred.add(row.player_id)
        if outcome.flagged:
            flagged_pred.add(row.player_id)

    aim = ConfusionMatrix.from_sets(aim_pred, truth_aim, population)
    info = ConfusionMatrix.from_sets(info_pred, truth_info, population)
    behavioral = ConfusionMatrix.from_sets(
        aim_pred | info_pred, truth_cheaters, population
    )
    flagged = ConfusionMatrix.from_sets(
        flagged_pred, truth_cheaters, population
    )
    reported = ConfusionMatrix.from_sets(
        reported_pred, truth_cheaters, population
    )
    return {
        "thresholds": thresholds_to_dict(thresholds),
        "aim": aim.as_dict(),
        "info": info.as_dict(),
        "flagged": flagged.as_dict(),
        "behavioral": behavioral.as_dict(),
        "flag_reported": reported.as_dict(),
        "macro_f1": (_f1_value(aim) + _f1_value(info)) / 2.0,
    }


def tune_thresholds(
    rows: Sequence[AntiCheatFeatureRow],
    truth_types: Mapping[str, str],
    *,
    grid: TuningGrid = DEFAULT_TUNING_GRID,
    top_n: int = 10,
) -> dict[str, Any]:
    """Grid-search thresholds for macro aim/info F1 with deterministic ties.

    Primary objective: mean F1 of ``flag_aim`` vs truth ``aim`` and
    ``flag_info`` vs truth ``info``. Ties break on overall ``flagged`` F1,
    overall ``flagged`` precision, type-specific precision, then candidate
    order. ``min_reports`` participates through the overall metrics.
    """

    _validate_truth_types(truth_types)
    _validate_row_players(rows, truth_types)
    population = set(truth_types)
    truth_aim = {
        player_id
        for player_id, label in truth_types.items()
        if label == TRUTH_AIM
    }
    truth_info = {
        player_id
        for player_id, label in truth_types.items()
        if label == TRUTH_INFO
    }
    truth_cheaters = truth_aim | truth_info

    scored: list[
        tuple[tuple[float, float, float, float, float], int, AntiCheatThresholds]
    ] = []
    for index, thresholds in enumerate(grid.candidates()):
        # Scoring only needs set membership counts; keep this loop lean.
        aim_pred: set[str] = set()
        info_pred: set[str] = set()
        flagged_pred: set[str] = set()
        for row in rows:
            outcome = evaluate_row(row, thresholds)
            if outcome.flag_aim:
                aim_pred.add(row.player_id)
            if outcome.flag_info:
                info_pred.add(row.player_id)
            if outcome.flagged:
                flagged_pred.add(row.player_id)
        aim = ConfusionMatrix.from_sets(aim_pred, truth_aim, population)
        info = ConfusionMatrix.from_sets(info_pred, truth_info, population)
        flagged = ConfusionMatrix.from_sets(
            flagged_pred, truth_cheaters, population
        )
        score = (
            (_f1_value(aim) + _f1_value(info)) / 2.0,
            _f1_value(flagged),
            _precision_value(flagged),
            _precision_value(aim),
            _precision_value(info),
        )
        scored.append((score, index, thresholds))

    scored.sort(key=lambda item: (item[0], -item[1]), reverse=True)
    top_candidates = []
    for score, _index, thresholds in scored[:top_n]:
        metrics = _candidate_metrics(
            rows,
            thresholds,
            population,
            truth_aim,
            truth_info,
            truth_cheaters,
        )
        top_candidates.append(
            {
                "score": {
                    "macro_f1": score[0],
                    "flagged_f1": score[1],
                    "flagged_precision": score[2],
                    "aim_precision": score[3],
                    "info_precision": score[4],
                },
                **metrics,
            }
        )
    best = top_candidates[0]
    return {
        "objective": (
            "maximize mean F1 of flag_aim vs truth aim and flag_info vs truth "
            "info; tie-break flagged F1, flagged precision, aim precision, "
            "info precision, candidate order"
        ),
        "candidates_evaluated": len(scored),
        "grid": grid.as_dict(),
        "best_thresholds": best["thresholds"],
        "best_metrics": {
            "aim": best["aim"],
            "info": best["info"],
            "flagged": best["flagged"],
            "behavioral": best["behavioral"],
            "flag_reported": best["flag_reported"],
            "macro_f1": best["macro_f1"],
        },
        "top_candidates": top_candidates,
    }


__all__ = [
    "ANTI_CHEAT_EVALUATION_COLUMNS",
    "AntiCheatFeatureRow",
    "ConfusionMatrix",
    "DEFAULT_TUNING_GRID",
    "PlayerPrediction",
    "RULE_REASON_ORDER",
    "RuleOutcome",
    "TRUTH_AIM",
    "TRUTH_INFO",
    "TRUTH_NONE",
    "TRUTH_TYPES",
    "TuningGrid",
    "aggregate_player_predictions",
    "evaluate_anti_cheat",
    "evaluate_row",
    "thresholds_to_dict",
    "tune_thresholds",
]
