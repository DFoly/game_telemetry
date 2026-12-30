"""spark-submit entry point for streaming-vs-batch reconciliation."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence

from spark.batch.batch_gold_model import (
    DEFAULT_GOLD_ROOT,
    parse_date_range,
)
from spark.batch.batch_reconciliation import (
    DEFAULT_RECONCILIATION_TOLERANCE,
    reconcile_date_range,
)
from spark.utils.session import build_spark_session

BATCH_RECONCILIATION_MARKER = "BATCH_RECONCILIATION_JSON="


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Compare daily batch Gold metrics with streaming Gold rollups "
            "for an inclusive UTC date range."
        )
    )
    parser.add_argument("--start-date", required=True, help="YYYY-MM-DD")
    parser.add_argument("--end-date", required=True, help="YYYY-MM-DD")
    parser.add_argument("--gold-root", default=DEFAULT_GOLD_ROOT)
    parser.add_argument(
        "--tolerance", type=float, default=DEFAULT_RECONCILIATION_TOLERANCE
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        date_range = parse_date_range(args.start_date, args.end_date)
    except ValueError as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        return 2
    if args.tolerance < 0:
        print("FAIL: tolerance must not be negative", file=sys.stderr)
        return 2

    spark = build_spark_session("batch-reconciliation")
    try:
        summary = reconcile_date_range(
            spark,
            date_range,
            gold_root=args.gold_root,
            tolerance=args.tolerance,
        )
    finally:
        spark.stop()
    print(
        f"{BATCH_RECONCILIATION_MARKER}"
        f"{json.dumps(summary, sort_keys=True)}"
    )
    print(
        "Reconciled batch vs streaming for "
        f"{summary['start_date']}..{summary['end_date']}: "
        f"{summary['rows']} rows, {summary['failed']} failed"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
