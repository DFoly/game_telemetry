"""Lifecycle helpers for groups of Structured Streaming queries."""

from __future__ import annotations

import time
from collections.abc import Iterable

from pyspark.sql.streaming import StreamingQuery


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
