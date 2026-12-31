"""spark-submit entry point for daily batch Gold rebuilds."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence

from spark.batch.batch_gold import run_batch_gold
from spark.batch.batch_gold_model import (
    DEFAULT_GOLD_ROOT,
    DEFAULT_SILVER_ROOT,
    parse_date_range,
)
from spark.utils.session import build_spark_session

BATCH_GOLD_MARKER = "BATCH_GOLD_JSON="


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Rebuild daily batch Gold tables for an inclusive UTC date range."
        )
    )
    parser.add_argument("--start-date", required=True, help="YYYY-MM-DD")
    parser.add_argument("--end-date", required=True, help="YYYY-MM-DD")
    parser.add_argument("--silver-root", default=DEFAULT_SILVER_ROOT)
    parser.add_argument("--gold-root", default=DEFAULT_GOLD_ROOT)
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        date_range = parse_date_range(args.start_date, args.end_date)
    except ValueError as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        return 2

    spark = build_spark_session("batch-gold")
    try:
        summary = run_batch_gold(
            spark,
            date_range,
            silver_root=args.silver_root,
            gold_root=args.gold_root,
        )
    finally:
        spark.stop()
    print(f"{BATCH_GOLD_MARKER}{json.dumps(summary, sort_keys=True)}")
    print(
        "Rebuilt batch Gold for "
        f"{summary['start_date']}..{summary['end_date']}: "
        + ", ".join(
            f"{table}={count}"
            for table, count in summary["counts"].items()
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
