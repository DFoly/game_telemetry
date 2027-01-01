"""Pure tests for hidden-truth anti-cheat rule evaluation and tuning."""

from __future__ import annotations

from typing import Any

import pytest

from spark.anti_cheat_evaluation import (
    ANTI_CHEAT_EVALUATION_COLUMNS,
    AntiCheatFeatureRow,
    ConfusionMatrix,
    TuningGrid,
    evaluate_anti_cheat,
    evaluate_row,
    thresholds_to_dict,
    tune_thresholds,
)
from spark.streaming.gold_model import (
    ANTI_CHEAT_TABLE,
    FORBIDDEN_TRUTH_COLUMNS,
    GOLD_COLUMNS,
    AntiCheatThresholds,
)

BASE_TIME = "2026-01-05T18:00:00+00:00"


def _row(player_id: str, **overrides: Any) -> AntiCheatFeatureRow:
    data: dict[str, Any] = {
        "player_id": player_id,
        "window_start": BASE_TIME,
        "damage_events": 10,
        "accuracy": 0.2,
        "headshot_rate": 0.1,
        "mean_reaction_ms": 500.0,
        "pre_aim_ratio": 0.1,
        "reports_received": 0,
        "flag_aim": False,
        "flag_info": False,
        "flag_reported": False,
        "flagged": False,
    }
    data.update(overrides)
    return AntiCheatFeatureRow.from_mapping(data)


def _aim_row(player_id: str, **overrides: Any) -> AntiCheatFeatureRow:
    return _row(player_id, accuracy=0.8, **overrides)


def _info_row(player_id: str, **overrides: Any) -> AntiCheatFeatureRow:
    return _row(player_id, pre_aim_ratio=0.8, **overrides)


def test_evaluation_columns_are_production_only() -> None:
    columns = set(ANTI_CHEAT_EVALUATION_COLUMNS)
    assert columns <= set(GOLD_COLUMNS[ANTI_CHEAT_TABLE])
    assert not columns & FORBIDDEN_TRUTH_COLUMNS


def test_confusion_matrix_metrics_and_zero_denominators() -> None:
    empty = ConfusionMatrix.from_pairs([])
    assert empty.precision is None
    assert empty.recall is None
    assert empty.f1 is None
    assert empty.false_positive_rate is None

    negatives = ConfusionMatrix.from_pairs([(False, False), (False, False)])
    assert negatives.precision is None
    assert negatives.recall is None
    assert negatives.f1 is None
    assert negatives.false_positive_rate == 0.0

    false_positive = ConfusionMatrix.from_pairs([(True, False)])
    assert false_positive.precision == 0.0
    assert false_positive.recall is None
    assert false_positive.f1 is None
    assert false_positive.false_positive_rate == 1.0

    mixed = ConfusionMatrix.from_pairs(
        [(True, True), (True, False), (False, True), (False, False)]
    )
    assert mixed.as_dict()["true_positive"] == 1
    assert mixed.precision == 0.5
    assert mixed.recall == 0.5
    assert mixed.f1 == 0.5


def test_evaluate_anti_cheat_by_player_and_truth_type() -> None:
    truth = {
        "p_aim": "aim",
        "p_info": "info",
        "p_false_report": "none",
        "p_normal": "none",
        "p_missing": "aim",
    }
    rows = [
        _aim_row("p_aim"),
        _info_row("p_info"),
        _row("p_false_report", reports_received=3),
        _row("p_normal"),
    ]
    report = evaluate_anti_cheat(rows, truth, AntiCheatThresholds())

    players = report["players"]
    assert players["truth_total"] == 5
    assert players["observed"] == 4
    assert players["unobserved"] == 1
    assert players["truth_counts"] == {"aim": 2, "info": 1, "none": 2}
    assert players["predicted_counts"] == {
        "flagged": 3,
        "behavioral": 2,
        "flag_aim": 1,
        "flag_info": 1,
        "flag_reported": 1,
    }

    flagged = report["player_level"]["flagged"]
    assert flagged["true_positive"] == 2
    assert flagged["false_positive"] == 1
    assert flagged["false_negative"] == 1
    assert flagged["true_negative"] == 1
    assert flagged["precision"] == pytest.approx(2 / 3)
    assert flagged["recall"] == pytest.approx(2 / 3)

    behavioral = report["player_level"]["behavioral"]
    assert behavioral["true_positive"] == 2
    assert behavioral["false_positive"] == 0
    assert behavioral["false_negative"] == 1
    assert behavioral["precision"] == 1.0
    assert behavioral["recall"] == pytest.approx(2 / 3)

    aim = report["player_level"]["flag_aim"]
    assert aim["true_positive"] == 1
    assert aim["false_positive"] == 0
    assert aim["false_negative"] == 1
    assert aim["precision"] == 1.0
    assert aim["recall"] == 0.5

    info = report["player_level"]["flag_info"]
    assert info["true_positive"] == 1
    assert info["false_positive"] == 0
    assert info["false_negative"] == 0
    assert info["precision"] == 1.0
    assert info["recall"] == 1.0

    reported = report["player_level"]["flag_reported"]
    assert reported["true_positive"] == 0
    assert reported["false_positive"] == 1
    assert reported["precision"] == 0.0
    assert reported["recall"] == 0.0

    assert report["by_truth_type"]["aim"]["players"] == 2
    assert report["by_truth_type"]["aim"]["predicted_counts"]["flagged"] == 1
    assert report["by_truth_type"]["info"]["predicted_counts"]["flag_info"] == 1
    assert (
        report["by_truth_type"]["none"]["predicted_counts"]["flag_reported"]
        == 1
    )

    assert report["rule_counts"]["aim:accuracy"]["total"] == 1
    assert report["rule_counts"]["aim:accuracy"]["aim"] == 1
    assert report["rule_counts"]["info:pre_aim"]["info"] == 1
    assert report["rule_counts"]["reported"]["none"] == 1
    assert report["window_level"]["rows"] == 4
    assert report["stored_flags_match"] is False
    assert report["stored_flag_mismatches"] == 3


def test_player_aggregation_ors_multiple_windows() -> None:
    truth = {"p_aim": "aim", "p_none": "none"}
    rows = [
        _row("p_aim", window_start="2026-01-05T18:00:00+00:00"),
        _aim_row("p_aim", window_start="2026-01-05T19:00:00+00:00"),
        _row("p_none", window_start="2026-01-05T18:00:00+00:00"),
    ]
    report = evaluate_anti_cheat(rows, truth, AntiCheatThresholds())
    assert report["player_level"]["flag_aim"]["true_positive"] == 1
    assert report["player_level"]["flag_aim"]["precision"] == 1.0
    assert report["player_level"]["flag_aim"]["recall"] == 1.0
    window_aim = report["window_level"]["flag_aim"]
    assert window_aim["true_positive"] == 1
    assert window_aim["false_negative"] == 1
    assert window_aim["true_negative"] == 1
    assert window_aim["recall"] == 0.5


def test_stored_flags_match_recomputed_flags() -> None:
    thresholds = AntiCheatThresholds()
    feature = _row("p_aim", accuracy=0.8)
    outcome = evaluate_row(feature, thresholds)
    stored = _row(
        "p_aim",
        accuracy=0.8,
        flag_aim=outcome.flag_aim,
        flag_info=outcome.flag_info,
        flag_reported=outcome.flag_reported,
        flagged=outcome.flagged,
    )
    report = evaluate_anti_cheat(
        [stored], {"p_aim": "aim"}, thresholds
    )
    assert report["stored_flags_match"] is True
    assert report["stored_flag_mismatches"] == 0


def test_evaluation_validates_truth_labels_and_players() -> None:
    with pytest.raises(ValueError, match="unsupported cheater_type"):
        evaluate_anti_cheat([], {"p": "banana"})
    with pytest.raises(ValueError, match="missing from hidden truth"):
        evaluate_anti_cheat([_row("p_unknown")], {"p": "none"})


def test_thresholds_to_dict_matches_rule_fields() -> None:
    thresholds = AntiCheatThresholds()
    assert thresholds_to_dict(thresholds) == {
        "min_damage_events": 8,
        "aim_accuracy": 0.45,
        "aim_headshot_rate": 0.45,
        "reaction_time_ms": 350.0,
        "info_pre_aim_ratio": 0.40,
        "min_reports": 3,
    }


def test_tune_thresholds_selects_best_and_breaks_ties() -> None:
    truth = {
        "p_aim": "aim",
        "p_info": "info",
        "p_none": "none",
        "p_report_fp": "none",
    }
    rows = [
        _row("p_aim", accuracy=0.7),
        _row("p_info", pre_aim_ratio=0.6),
        _row("p_none", accuracy=0.25, pre_aim_ratio=0.2),
        _row(
            "p_report_fp",
            accuracy=0.25,
            pre_aim_ratio=0.2,
            reports_received=2,
        ),
    ]
    grid = TuningGrid(
        min_damage_events=(5,),
        aim_accuracy=(0.5, 0.8),
        aim_headshot_rate=(0.2,),
        reaction_time_ms=(400.0,),
        info_pre_aim_ratio=(0.5, 0.7),
        min_reports=(2, 3),
    )
    result = tune_thresholds(rows, truth, grid=grid, top_n=4)
    assert result["candidates_evaluated"] == 8
    assert result["best_thresholds"] == {
        "min_damage_events": 5,
        "aim_accuracy": 0.5,
        "aim_headshot_rate": 0.2,
        "reaction_time_ms": 400.0,
        "info_pre_aim_ratio": 0.5,
        "min_reports": 3,
    }
    best = result["best_metrics"]
    assert best["macro_f1"] == pytest.approx(1.0)
    assert best["aim"]["precision"] == 1.0
    assert best["aim"]["recall"] == 1.0
    assert best["info"]["precision"] == 1.0
    assert best["info"]["recall"] == 1.0
    # min_reports=2 causes a report false positive; min_reports=3 avoids it.
    assert best["flagged"]["precision"] == 1.0
    assert best["flagged"]["recall"] == 1.0
    assert len(result["top_candidates"]) == 4
    assert result["top_candidates"][0]["score"]["macro_f1"] == pytest.approx(
        1.0
    )
    assert result == tune_thresholds(rows, truth, grid=grid, top_n=4)
