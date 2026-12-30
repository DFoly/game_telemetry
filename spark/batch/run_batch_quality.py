"""spark-submit entry point for batch Gold quality gates."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence

from spark.batch.batch_gold_model import (
    DEFAULT_GOLD_ROOT,
    DEFAULT_SILVER_ROOT,
    parse_date_range,
)
from spark.batch.batch_quality import run_batch_quality
from spark.utils.session import build_spark_session

BATCH_QUALITY_MARKER = "BATCH_QUALITY_JSON="


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Validate batch Gold tables and streaming reconciliation for an "
            "inclusive UTC date range."
        )
    )
    parser.add_argument("--start-date", required=True, help="YYYY-MM-DD")
    parser.add_argument("--end-date", required=True, help="YYYY-MM-DD")
    parser.add_argument(
        "--scope",
        choices=("batch", "reconciliation", "all"),
        default="all",
    )
    parser.add_argument("--gold-root", default=DEFAULT_GOLD_ROOT)
    parser.add_argument("--silver-root", default=DEFAULT_SILVER_ROOT)
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        date_range = parse_date_range(args.start_date, args.end_date)
    except ValueError as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        return 2

    spark = build_spark_session("batch-quality-gates")
    try:
        summary = run_batch_quality(
            spark,
            date_range,
            scope=args.scope,
            gold_root=args.gold_root,
            silver_root=args.silver_root,
        )
    finally:
        spark.stop()
    print(f"{BATCH_QUALITY_MARKER}{json.dumps(summary, sort_keys=True)}")
    if not summary["passed"]:
        print("FAIL: batch quality gates failed:", file=sys.stderr)
        for issue in summary["issues"]:
            print(f"  - {issue}", file=sys.stderr)
        return 1
    print(
        "PASS: batch quality gates for "
        f"{summary['start_date']}..{summary['end_date']} "
        f"({', '.join(summary['tables'])})"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
