"""Pure expectations for Step 5 Silver-layer reconciliation."""

from __future__ import annotations

import hashlib
from collections import Counter, defaultdict
from collections.abc import Iterable
from dataclasses import dataclass

from spark.reconciliation import EXPECTED_TOPICS


def event_ids_checksum(event_ids: Iterable[str]) -> str:
    """Hash sorted event IDs exactly as the Spark verification job does."""

    ordered = sorted(event_ids)
    return hashlib.sha256("\n".join(ordered).encode("utf-8")).hexdigest()


@dataclass(frozen=True, slots=True)
class ExpectedSilverTopic:
    """Expected row counts and unique identifiers for one Silver topic."""

    normal_records: int
    corrupt_records: int
    unique_event_ids: int
    event_ids_checksum: str


def expected_silver_from_dump_lines(lines: Iterable[object]) -> dict[str, ExpectedSilverTopic]:
    """Derive Bronze and Silver expectations from a Step 5 dump.

    Normal lines are replayed through Bronze and should collapse to one Silver
    row per unique ``event_id``. Malformed, schema-changed and otherwise
    invalid lines are expected in the Bronze DLQ, not in Silver.
    """

    normal: Counter[str] = Counter()
    corrupt: Counter[str] = Counter()
    event_ids: dict[str, set[str]] = defaultdict(set)

    for line in lines:
        topic = str(getattr(line, "topic"))
        event = getattr(line, "event", None)
        kind = getattr(line, "kind")
        if kind == "normal" and event is not None:
            normal[topic] += 1
            event_ids[topic].add(str(event.event_id))
        else:
            corrupt[topic] += 1

    result: dict[str, ExpectedSilverTopic] = {}
    for topic in EXPECTED_TOPICS:
        ids = event_ids.get(topic, set())
        result[topic] = ExpectedSilverTopic(
            normal_records=normal.get(topic, 0),
            corrupt_records=corrupt.get(topic, 0),
            unique_event_ids=len(ids),
            event_ids_checksum=event_ids_checksum(ids),
        )
    return result
