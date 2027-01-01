"""Export anti-cheat feature rows for offline hidden-truth evaluation."""

from __future__ import annotations

import argparse
import json
from collections.abc import Sequence
from typing import Any

from pyspark.sql import SparkSession

from spark.anti_cheat_evaluation import ANTI_CHEAT_EVALUATION_COLUMNS
from spark.gold_reconciliation import wire_value
from spark.streaming.gold_model import (
    ANTI_CHEAT_FLAGS_SCHEMA,
    ANTI_CHEAT_TABLE,
    DEFAULT_GOLD_ROOT,
    FORBIDDEN_TRUTH_COLUMNS,
    gold_paths,
)
from spark.utils.delta import read_delta
from spark.utils.fs import path_exists
from spark.utils.schema import schema_matches
from spark.utils.session import build_spark_session

FEATURES_MARKER = "ANTI_CHEAT_FEATURES_JSON="


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Export gold.anti_cheat_flags feature rows for offline evaluation "
            "against hidden PlayerTruth. Hidden truth columns are rejected."
        )
    )
    parser.add_argument("--gold-root", default=DEFAULT_GOLD_ROOT)
    return parser.parse_args(argv)


def export_anti_cheat_features(
    spark: SparkSession, *, gold_root: str = DEFAULT_GOLD_ROOT
) -> dict[str, Any]:
    """Read production anti-cheat rows and return JSON-serializable features."""

    path = gold_paths(ANTI_CHEAT_TABLE, gold_root=gold_root).gold
    if not path_exists(spark, path):
        raise RuntimeError(
            f"Gold table {path} does not exist; build it with "
            "`make verify-gold` or `make stream-gold` first"
        )
    frame = read_delta(spark, path)
    forbidden = sorted(
        column
        for column in frame.columns
        if column in FORBIDDEN_TRUTH_COLUMNS
    )
    if forbidden:
        raise RuntimeError(
            f"{path} contains hidden truth columns: {forbidden}"
        )
    if not schema_matches(frame.schema, ANTI_CHEAT_FLAGS_SCHEMA):
        raise RuntimeError(f"{path} schema does not match gold.anti_cheat_flags")
    missing = [
        column
        for column in ANTI_CHEAT_EVALUATION_COLUMNS
        if column not in frame.columns
    ]
    if missing:
        raise RuntimeError(f"{path} is missing export columns: {missing}")
    rows = [
        {
            column: wire_value(row[column])
            for column in ANTI_CHEAT_EVALUATION_COLUMNS
        }
        for row in frame.select(*ANTI_CHEAT_EVALUATION_COLUMNS).collect()
    ]
    rows.sort(
        key=lambda row: (
            str(row.get("window_start") or ""),
            str(row.get("player_id") or ""),
        )
    )
    return {
        "gold_root": gold_root,
        "table": ANTI_CHEAT_TABLE,
        "path": path,
        "row_count": len(rows),
        "rows": rows,
    }


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    spark = build_spark_session("anti-cheat-evaluation-export")
    try:
        payload = export_anti_cheat_features(
            spark, gold_root=args.gold_root
        )
    finally:
        spark.stop()
    print(
        f"{FEATURES_MARKER}{json.dumps(payload, sort_keys=True)}",
        flush=True,
    )
    print(
        f"Exported {payload['row_count']} anti-cheat feature rows from "
        f"{payload['path']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
