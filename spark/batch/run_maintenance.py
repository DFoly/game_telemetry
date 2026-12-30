"""spark-submit entry point for hourly Delta maintenance."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence

from spark.batch.batch_gold_model import (
    DEFAULT_BRONZE_ROOT,
    DEFAULT_GOLD_ROOT,
    DEFAULT_SILVER_ROOT,
)
from spark.batch.maintenance import (
    DEFAULT_VACUUM_RETAIN_HOURS,
    MIN_VACUUM_RETAIN_HOURS,
    run_maintenance,
)
from spark.utils.session import build_spark_session

MAINTENANCE_MARKER = "MAINTENANCE_JSON="


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Run Delta OPTIMIZE and VACUUM on all registered lakehouse tables."
        )
    )
    parser.add_argument("--bronze-root", default=DEFAULT_BRONZE_ROOT)
    parser.add_argument("--silver-root", default=DEFAULT_SILVER_ROOT)
    parser.add_argument("--gold-root", default=DEFAULT_GOLD_ROOT)
    parser.add_argument(
        "--vacuum-retain-hours",
        type=int,
        default=DEFAULT_VACUUM_RETAIN_HOURS,
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    if args.vacuum_retain_hours < MIN_VACUUM_RETAIN_HOURS:
        print(
            "FAIL: vacuum_retain_hours must be at least "
            f"{MIN_VACUUM_RETAIN_HOURS}",
            file=sys.stderr,
        )
        return 2

    spark = build_spark_session("batch-maintenance")
    try:
        summary = run_maintenance(
            spark,
            bronze_root=args.bronze_root,
            silver_root=args.silver_root,
            gold_root=args.gold_root,
            vacuum_retain_hours=args.vacuum_retain_hours,
        )
    finally:
        spark.stop()
    print(f"{MAINTENANCE_MARKER}{json.dumps(summary, sort_keys=True)}")
    print(
        f"Maintenance complete: optimized={summary['optimized']}, "
        f"skipped={len(summary['skipped'])}, "
        f"vacuum_retain_hours={summary['vacuum_retain_hours']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
