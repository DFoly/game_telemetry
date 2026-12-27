"""Read Bronze/DLQ Delta tables and emit compact reconciliation aggregates."""

from __future__ import annotations

import argparse
import json
from collections.abc import Sequence
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark.reconciliation import (
    CANONICAL_SEPARATOR,
    CHECKSUM_SEPARATOR,
    NULL_FIELD,
    multiset_checksum,
)
from spark.streaming.bronze_model import (
    BRONZE_TOPICS,
    DEFAULT_BRONZE_ROOT,
    stream_paths,
)
from spark.utils.session import build_spark_session

RESULT_MARKER = "BRONZE_RECONCILIATION_JSON="


def _standard_base64(column):
    # Spark's base64() wraps long output with CRLF every 76 characters
    # (Apache Commons Codec). Python's base64.b64encode() does not, so strip
    # whitespace to make both sides encode the same bytes.
    return F.regexp_replace(F.base64(column), r"\s+", "")


def _fingerprint_column():
    encoded_key = F.coalesce(
        _standard_base64(F.col("key")), F.lit(NULL_FIELD)
    )
    encoded_value = F.coalesce(
        _standard_base64(F.col("value")), F.lit(NULL_FIELD)
    )
    timestamp_ms = F.coalesce(
        F.unix_millis(F.col("kafka_timestamp")).cast("string"),
        F.lit(NULL_FIELD),
    )
    canonical = F.concat_ws(
        CANONICAL_SEPARATOR,
        F.col("topic"),
        encoded_key,
        encoded_value,
        timestamp_ms,
    )
    return F.sha2(F.encode(canonical, "utf-8"), 256)


def _empty_checksum() -> str:
    return multiset_checksum(())


def _table_stats(
    spark: SparkSession,
    path: str,
    topics: Sequence[str],
) -> dict[str, Any]:
    frame = spark.read.format("delta").load(path)
    with_fingerprint: DataFrame = frame.select(
        "topic", "partition", "offset", "key", "value", "kafka_timestamp"
    ).withColumn("_fingerprint", _fingerprint_column()).cache()

    try:
        topic_rows = (
            with_fingerprint.groupBy("topic")
            .agg(
                F.count(F.lit(1)).alias("count"),
                F.sha2(
                    F.encode(
                        F.coalesce(
                            F.concat_ws(
                                CHECKSUM_SEPARATOR,
                                F.sort_array(F.collect_list("_fingerprint")),
                            ),
                            F.lit(""),
                        ),
                        "utf-8",
                    ),
                    256,
                ).alias("checksum"),
            )
            .collect()
        )
        partition_rows = (
            with_fingerprint.groupBy("topic", "partition")
            .agg(
                F.count(F.lit(1)).alias("count"),
                F.min("offset").alias("min_offset"),
                F.max("offset").alias("max_offset"),
                F.countDistinct("offset").alias("distinct_offsets"),
            )
            .collect()
        )
    finally:
        with_fingerprint.unpersist()

    results: dict[str, dict[str, Any]] = {}
    for row in topic_rows:
        results[str(row["topic"])] = {
            "count": int(row["count"]),
            "checksum": str(row["checksum"]),
            "partitions": {},
        }

    for row in partition_rows:
        topic = str(row["topic"])
        entry = results.setdefault(
            topic,
            {"count": 0, "checksum": _empty_checksum(), "partitions": {}},
        )
        entry["partitions"][str(int(row["partition"]))] = {
            "count": int(row["count"]),
            "min_offset": (
                None if row["min_offset"] is None else int(row["min_offset"])
            ),
            "max_offset": (
                None if row["max_offset"] is None else int(row["max_offset"])
            ),
            "distinct_offsets": int(row["distinct_offsets"]),
        }

    for topic in topics:
        results.setdefault(
            topic,
            {
                "count": 0,
                "checksum": _empty_checksum(),
                "partitions": {},
            },
        )
    return results


def collect_results(
    spark: SparkSession,
    *,
    topics: Sequence[str] = BRONZE_TOPICS,
    bronze_root: str = DEFAULT_BRONZE_ROOT,
) -> dict[str, Any]:
    bronze: dict[str, Any] = {}
    dlq: dict[str, Any] = {}
    for topic in topics:
        paths = stream_paths(topic, bronze_root=bronze_root)
        bronze[topic] = _table_stats(spark, paths.bronze, [topic])
        dlq[topic] = _table_stats(spark, paths.dlq, [topic])
    bronze_flat: dict[str, Any] = {}
    dlq_flat: dict[str, Any] = {}
    for topic in topics:
        bronze_flat.update(bronze[topic])
        dlq_flat.update(dlq[topic])
    return {"bronze": bronze_flat, "dlq": dlq_flat}


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Read Bronze and DLQ tables and emit reconciliation stats."
    )
    parser.add_argument("--bronze-root", default=DEFAULT_BRONZE_ROOT)
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    spark = build_spark_session("bronze-reconciliation")
    try:
        results = collect_results(spark, bronze_root=args.bronze_root)
        print(
            RESULT_MARKER + json.dumps(results, sort_keys=True),
            flush=True,
        )
    finally:
        spark.stop()
    return 0
