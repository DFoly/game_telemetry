#!/usr/bin/env python3
"""Evaluate gold.anti_cheat_flags rules against hidden PlayerTruth.

Hidden truth is generated from the scenario config in this host process and
never written to storage. A Spark job exports only production feature/flag
rows; evaluation and threshold tuning run in host Python and emit aggregate
metrics plus an optional JSON report.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from generators.config import load_config  # noqa: E402
from generators.dims import generate_dimensions  # noqa: E402
from scripts.verification_common import (  # noqa: E402
    VerificationError,
    collect_marker_json,
    require_services,
    spark_job_command,
)
from spark.anti_cheat_evaluation import (  # noqa: E402
    DEFAULT_TUNING_GRID,
    AntiCheatFeatureRow,
    evaluate_anti_cheat,
    tune_thresholds,
)
from spark.streaming.gold_model import (  # noqa: E402
    DEFAULT_GOLD_ROOT,
    FORBIDDEN_TRUTH_COLUMNS,
    AntiCheatThresholds,
)
from spark.verification.export_anti_cheat_features import (  # noqa: E402
    FEATURES_MARKER,
)

DEFAULT_SCENARIO = ROOT / "generators" / "scenarios" / "verify_step5.yaml"
EVALUATION_MARKER = "ANTI_CHEAT_EVALUATION_JSON="
SPARK_FILES = (
    "/opt/app/spark/verification/run_anti_cheat_export.py",
)
SERVICE_CONTAINERS = ("minio", "spark-master", "spark-worker")


def truth_types_from_scenario(scenario: Path) -> dict[str, str]:
    """Generate hidden truth labels from the deterministic scenario config."""

    config = load_config(scenario)
    dimensions = generate_dimensions(config)
    return {
        player_id: truth.cheater_type
        for player_id, truth in dimensions.hidden_truth.items()
    }


def parse_export_payload(payload: Mapping[str, Any]) -> list[AntiCheatFeatureRow]:
    """Validate and parse the Spark export marker payload."""

    raw_rows = payload.get("rows")
    if not isinstance(raw_rows, list):
        raise VerificationError("anti-cheat export payload has no rows list")
    expected_count = payload.get("row_count")
    if expected_count is not None and int(expected_count) != len(raw_rows):
        raise VerificationError(
            f"anti-cheat export row_count {expected_count} != "
            f"actual {len(raw_rows)}"
        )
    rows: list[AntiCheatFeatureRow] = []
    for index, raw in enumerate(raw_rows):
        if not isinstance(raw, Mapping):
            raise VerificationError(
                f"anti-cheat export row {index} is not an object"
            )
        truth_columns = sorted(
            set(raw) & FORBIDDEN_TRUTH_COLUMNS
        )
        if truth_columns:
            raise VerificationError(
                f"anti-cheat export row {index} contains hidden truth "
                f"columns: {truth_columns}"
            )
        try:
            rows.append(AntiCheatFeatureRow.from_mapping(raw))
        except (TypeError, ValueError) as exc:
            raise VerificationError(
                f"invalid anti-cheat export row {index}: {exc}"
            ) from exc
    keys = [(row.window_start, row.player_id) for row in rows]
    if len(keys) != len(set(keys)):
        raise VerificationError(
            "anti-cheat export contains duplicate (window_start, player_id) "
            "keys"
        )
    return rows


def _thresholds_from_args(args: argparse.Namespace) -> AntiCheatThresholds:
    return AntiCheatThresholds(
        min_damage_events=args.min_damage_events,
        aim_accuracy=args.aim_accuracy_threshold,
        aim_headshot_rate=args.aim_headshot_rate_threshold,
        reaction_time_ms=args.reaction_time_threshold_ms,
        info_pre_aim_ratio=args.info_pre_aim_ratio_threshold,
        min_reports=args.min_reports,
    )


def _validate_thresholds(
    parser: argparse.ArgumentParser, thresholds: AntiCheatThresholds
) -> None:
    if thresholds.min_damage_events < 0:
        parser.error("--min-damage-events must be zero or greater")
    if thresholds.min_reports < 0:
        parser.error("--min-reports must be zero or greater")
    for name in (
        "aim_accuracy",
        "aim_headshot_rate",
        "info_pre_aim_ratio",
    ):
        value = getattr(thresholds, name)
        if not 0.0 <= value <= 1.0:
            parser.error(
                f"--{name.replace('_', '-')}-threshold must be between 0 and 1"
            )
    if thresholds.reaction_time_ms < 0:
        parser.error(
            "--reaction-time-threshold-ms must be zero or greater"
        )


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    defaults = AntiCheatThresholds()
    parser = argparse.ArgumentParser(
        description=(
            "Evaluate gold.anti_cheat_flags against deterministic hidden "
            "PlayerTruth and optionally tune rule thresholds."
        )
    )
    parser.add_argument(
        "--scenario",
        type=Path,
        default=DEFAULT_SCENARIO,
        help="Scenario YAML used to generate hidden truth.",
    )
    parser.add_argument("--gold-root", default=DEFAULT_GOLD_ROOT)
    parser.add_argument(
        "--tune",
        action="store_true",
        help="Run the deterministic threshold grid search.",
    )
    parser.add_argument(
        "--top",
        type=int,
        default=10,
        help="Number of tuning candidates to report.",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=600.0,
        help="Spark export timeout in seconds.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Optional path for the full JSON evaluation report.",
    )
    parser.add_argument(
        "--log-path",
        type=Path,
        default=None,
        help="Optional path for the Spark export log.",
    )
    parser.add_argument(
        "--min-damage-events", type=int, default=defaults.min_damage_events
    )
    parser.add_argument(
        "--aim-accuracy-threshold", type=float, default=defaults.aim_accuracy
    )
    parser.add_argument(
        "--aim-headshot-rate-threshold",
        type=float,
        default=defaults.aim_headshot_rate,
    )
    parser.add_argument(
        "--reaction-time-threshold-ms",
        type=float,
        default=defaults.reaction_time_ms,
    )
    parser.add_argument(
        "--info-pre-aim-ratio-threshold",
        type=float,
        default=defaults.info_pre_aim_ratio,
    )
    parser.add_argument("--min-reports", type=int, default=defaults.min_reports)
    args = parser.parse_args(argv)
    thresholds = _thresholds_from_args(args)
    _validate_thresholds(parser, thresholds)
    if args.top <= 0:
        parser.error("--top must be positive")
    if args.timeout <= 0:
        parser.error("--timeout must be positive")
    args.thresholds = thresholds
    return args


def _export_features(
    gold_root: str,
    *,
    timeout: float,
    log_path: Path | None,
) -> dict[str, Any]:
    return collect_marker_json(
        spark_job_command(
            "/opt/app/spark/verification/run_anti_cheat_export.py",
            "--gold-root",
            gold_root,
        ),
        marker=FEATURES_MARKER,
        timeout=timeout,
        label="anti-cheat feature export",
        log_path=log_path,
    )


def _format_metric(data: Mapping[str, Any], key: str) -> str:
    value = data.get(key)
    if value is None:
        return "n/a"
    return f"{float(value):.3f}"


def _confusion_line(label: str, data: Mapping[str, Any]) -> str:
    return (
        f"  {label:<14} TP={data['true_positive']} "
        f"FP={data['false_positive']} FN={data['false_negative']} "
        f"TN={data['true_negative']} "
        f"precision={_format_metric(data, 'precision')} "
        f"recall={_format_metric(data, 'recall')} "
        f"f1={_format_metric(data, 'f1')}"
    )


def _format_evaluation(
    title: str, report: Mapping[str, Any]
) -> list[str]:
    evaluation = report["evaluation"]
    players = evaluation["players"]
    lines = [
        f"{title}:",
        (
            f"  players: truth={players['truth_total']} "
            f"observed={players['observed']} "
            f"unobserved={players['unobserved']} "
            f"types={players['truth_counts']}"
        ),
        "  player-level:",
    ]
    for signal in ("flagged", "behavioral", "flag_aim", "flag_info", "flag_reported"):
        lines.append(
            _confusion_line(signal, evaluation["player_level"][signal])
        )
    lines.append("  by truth type:")
    for label, entry in evaluation["by_truth_type"].items():
        counts = entry["predicted_counts"]
        lines.append(
            f"  {label:<14} players={entry['players']} "
            f"flagged={counts['flagged']} behavioral={counts['behavioral']} "
            f"flag_aim={counts['flag_aim']} flag_info={counts['flag_info']} "
            f"flag_reported={counts['flag_reported']}"
        )
    lines.append("  window-level:")
    for signal in ("flagged", "behavioral", "flag_aim", "flag_info"):
        lines.append(
            _confusion_line(signal, evaluation["window_level"][signal])
        )
    lines.append(
        f"  stored flags match thresholds: "
        f"{evaluation['stored_flags_match']} "
        f"(mismatched rows: {evaluation['stored_flag_mismatches']})"
    )
    return lines


def _format_report(report: Mapping[str, Any]) -> str:
    lines = _format_evaluation("Baseline evaluation", report)
    tuning = report.get("tuning")
    if tuning is not None:
        best = tuning["best_thresholds"]
        lines.append("")
        lines.append("Tuning:")
        lines.append(
            f"  candidates evaluated: {tuning['candidates_evaluated']}"
        )
        lines.append(
            f"  objective: {tuning['objective']}"
        )
        lines.append(f"  best thresholds: {best}")
        lines.append(
            f"  best macro_f1: {tuning['best_metrics']['macro_f1']:.3f}"
        )
        lines.append(
            _confusion_line("best aim", tuning["best_metrics"]["aim"])
        )
        lines.append(
            _confusion_line("best info", tuning["best_metrics"]["info"])
        )
        lines.append(
            _confusion_line(
                "best flagged", tuning["best_metrics"]["flagged"]
            )
        )
    return "\n".join(lines)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        require_services(
            containers=SERVICE_CONTAINERS,
            spark_files=SPARK_FILES,
            spark_message=(
                "the Spark image does not contain the Step 10 export job; "
                "rebuild it with `make up-core`"
            ),
        )
        truth_types = truth_types_from_scenario(args.scenario)
        payload = _export_features(
            args.gold_root,
            timeout=args.timeout,
            log_path=args.log_path,
        )
        rows = parse_export_payload(payload)
        report: dict[str, Any] = {
            "scenario": str(args.scenario),
            "gold_root": args.gold_root,
            "row_count": len(rows),
            "evaluation": evaluate_anti_cheat(
                rows, truth_types, args.thresholds
            ),
        }
        if args.tune:
            tuning = tune_thresholds(
                rows,
                truth_types,
                grid=DEFAULT_TUNING_GRID,
                top_n=args.top,
            )
            tuned_thresholds = AntiCheatThresholds(**tuning["best_thresholds"])
            report["tuning"] = tuning
            report["tuned_evaluation"] = evaluate_anti_cheat(
                rows, truth_types, tuned_thresholds
            )
        print(_format_report(report))
        if args.output is not None:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(
                json.dumps(report, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
        print(
            f"{EVALUATION_MARKER}{json.dumps(report, sort_keys=True)}",
            flush=True,
        )
    except VerificationError as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
