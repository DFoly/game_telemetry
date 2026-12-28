"""Read Bronze/Silver/quarantine tables and emit compact verification stats."""

from __future__ import annotations

import argparse
import json
from collections.abc import Sequence
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.silver_reconciliation import event_ids_checksum
from spark.streaming.bronze_model import (
    DEFAULT_BRONZE_ROOT,
    stream_paths as bronze_stream_paths,
)
from spark.streaming.silver_model import (
    DEFAULT_SILVER_ROOT,
    SILVER_TOPICS,
    silver_paths,
)
from spark.utils.session import build_spark_session

RESULT_MARKER = "SILVER_RECONCILIATION_JSON="


def _delta_identifier(path: str) -> str:
    return f"delta.`{path.replace('`', '``')}`"


def _table_count(spark: SparkSession, path: str) -> int:
    return int(spark.read.format("delta").load(path).count())


def _silver_stats(spark: SparkSession, path: str) -> dict[str, Any]:
    frame = spark.read.format("delta").load(path)
    row = frame.agg(
        F.count(F.lit(1)).alias("count"),
        F.countDistinct("event_id").alias("distinct_event_ids"),
        F.sha2(
            F.encode(
                F.coalesce(
                    F.concat_ws(
                        "\n", F.sort_array(F.collect_list("event_id"))
                    ),
                    F.lit(""),
                ),
                "utf-8",
            ),
            256,
        ).alias("event_ids_checksum"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("dt").isNull()
                    | (F.col("dt") != F.to_date(F.col("event_time"))),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("invalid_dt_rows"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("ingest_time") < F.col("event_time"), 1
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("invalid_ingest_rows"),
    ).collect()[0]

    detail = spark.sql(
        f"DESCRIBE DETAIL {_delta_identifier(path)}"
    ).collect()[0]
    partition_columns = list(detail["partitionColumns"] or [])
    return {
        "count": int(row["count"]),
        "distinct_event_ids": int(row["distinct_event_ids"]),
        "event_ids_checksum": str(row["event_ids_checksum"]),
        "invalid_dt_rows": int(row["invalid_dt_rows"]),
        "invalid_ingest_rows": int(row["invalid_ingest_rows"]),
        "partition_columns": partition_columns,
    }


def _quarantine_stats(spark: SparkSession, path: str) -> dict[str, Any]:
    frame = spark.read.format("delta").load(path)
    rows = (
        frame.groupBy("failed_stage", "error_reason")
        .agg(F.count(F.lit(1)).alias("count"))
        .collect()
    )
    by_reason = {
        f"{row['failed_stage']}:{row['error_reason']}": int(row["count"])
        for row in rows
    }
    return {
        "count": sum(by_reason.values()),
        "by_reason": dict(sorted(by_reason.items())),
    }


def collect_results(
    spark: SparkSession,
    *,
    topics: Sequence[str] = SILVER_TOPICS,
    bronze_root: str = DEFAULT_BRONZE_ROOT,
    silver_root: str = DEFAULT_SILVER_ROOT,
) -> dict[str, Any]:
    bronze: dict[str, Any] = {}
    bronze_dlq: dict[str, Any] = {}
    silver: dict[str, Any] = {}
    silver_dlq: dict[str, Any] = {}

    for topic in topics:
        bronze_paths = bronze_stream_paths(
            topic, bronze_root=bronze_root
        )
        silver_target = silver_paths(
            topic, bronze_root=bronze_root, silver_root=silver_root
        )
        bronze[topic] = _table_count(spark, bronze_paths.bronze)
        bronze_dlq[topic] = _table_count(spark, bronze_paths.dlq)
        silver[topic] = _silver_stats(spark, silver_target.silver)
        silver_dlq[topic] = _quarantine_stats(
            spark, silver_target.dlq
        )

    return {
        "bronze": bronze,
        "bronze_dlq": bronze_dlq,
        "silver": silver,
        "silver_dlq": silver_dlq,
    }


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Read Bronze, Silver and Silver quarantine tables and emit "
            "reconciliation stats."
        )
    )
    parser.add_argument("--bronze-root", default=DEFAULT_BRONZE_ROOT)
    parser.add_argument("--silver-root", default=DEFAULT_SILVER_ROOT)
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    spark = build_spark_session("silver-reconciliation")
    try:
        results = collect_results(
            spark,
            bronze_root=args.bronze_root,
            silver_root=args.silver_root,
        )
        print(
            RESULT_MARKER + json.dumps(results, sort_keys=True),
            flush=True,
        )
    finally:
        spark.stop()
    return 0


__all__ = [
    "RESULT_MARKER",
    "collect_results",
    "event_ids_checksum",
    "main",
]
