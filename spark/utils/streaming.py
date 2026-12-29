"""Lifecycle and CLI helpers for groups of Structured Streaming queries."""

from __future__ import annotations

import argparse
import time
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import contextmanager

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

DEFAULT_BOOTSTRAP_SERVERS = "kafka:9092"
DEFAULT_TRIGGER_INTERVAL = "10 seconds"


def add_stream_arguments(
    parser: argparse.ArgumentParser,
    *,
    topics: Sequence[str],
    dlq_topic: str,
    topic_help: str,
) -> None:
    """Add CLI options shared by Kafka/Delta streaming jobs."""

    parser.add_argument(
        "--topic",
        action="append",
        choices=topics,
        dest="topics",
        help=topic_help,
    )
    parser.add_argument(
        "--bootstrap-servers", default=DEFAULT_BOOTSTRAP_SERVERS
    )
    parser.add_argument("--dlq-topic", default=dlq_topic)
    parser.add_argument(
        "--trigger-interval",
        default=DEFAULT_TRIGGER_INTERVAL,
        help="Spark processing-time trigger for live mode.",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Process everything currently available, then exit.",
    )


def finalize_stream_arguments(
    parser: argparse.ArgumentParser,
    args: argparse.Namespace,
    *,
    topics: Sequence[str],
) -> argparse.Namespace:
    """Deduplicate topic arguments and validate shared stream options."""

    args.topics = list(dict.fromkeys(args.topics or topics))
    if not args.once and not args.trigger_interval.strip():
        parser.error("--trigger-interval must not be empty")
    return args


def stream_app_suffix(
    topics: Sequence[str], all_topics: Sequence[str]
) -> str:
    """Return a compact app-name suffix for a selected topic list."""

    if list(topics) == list(all_topics):
        return "all"
    return "-".join(topics)


def start_foreach_batch_query(
    source: DataFrame,
    write_batch: Callable[[DataFrame, int], None],
    *,
    checkpoint_location: str,
    query_name: str,
    once: bool,
    trigger_interval: str,
    output_mode: str | None = None,
) -> StreamingQuery:
    """Start a foreachBatch query with the standard checkpoint and trigger."""

    writer = (
        source.writeStream.foreachBatch(write_batch)
        .option("checkpointLocation", checkpoint_location)
        .queryName(query_name)
    )
    if output_mode is not None:
        writer = writer.outputMode(output_mode)
    if once:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=trigger_interval)
    return writer.start()


@contextmanager
def managed_streaming_queries(
    spark: SparkSession,
) -> Iterator[list[StreamingQuery]]:
    """Collect started queries and always stop them and Spark on exit."""

    queries: list[StreamingQuery] = []
    try:
        yield queries
    finally:
        stop_queries(queries)
        spark.stop()


def wait_for_queries(
    queries: Iterable[StreamingQuery], *, expect_completion: bool
) -> None:
    """Wait while queries run; fail promptly when one terminates with an error."""

    queries = list(queries)
    while True:
        inactive = [query for query in queries if not query.isActive]
        for query in inactive:
            error = query.exception()
            if error is not None:
                raise error

        active = len(inactive) < len(queries)
        if not active:
            return
        if not expect_completion and inactive:
            names = ", ".join(query.name for query in inactive)
            raise RuntimeError(f"streaming query stopped unexpectedly: {names}")
        time.sleep(1)


def stop_queries(queries: Iterable[StreamingQuery]) -> None:
    """Best-effort stop for every active query in a group."""

    for query in queries:
        if query.isActive:
            try:
                query.stop()
            except Exception:
                pass
