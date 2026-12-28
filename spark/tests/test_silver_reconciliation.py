"""Pure expectations used by the Step 5 Silver verifier."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass

from spark.reconciliation import EXPECTED_TOPICS
from spark.silver_reconciliation import (
    event_ids_checksum,
    expected_silver_from_dump_lines,
)


@dataclass(frozen=True)
class _Event:
    event_id: str


@dataclass(frozen=True)
class _Line:
    topic: str
    event: _Event | None
    kind: str


def _line(topic: str, event_id: str | None, kind: str = "normal") -> _Line:
    return _Line(
        topic=topic,
        event=_Event(event_id) if event_id is not None else None,
        kind=kind,
    )


def test_event_ids_checksum_matches_sorted_sha256() -> None:
    expected = hashlib.sha256(b"a\nb\nc").hexdigest()

    assert event_ids_checksum(["c", "a", "b"]) == expected
    assert event_ids_checksum([]) == hashlib.sha256(b"").hexdigest()


def test_expected_silver_counts_duplicates_and_corrupt_records() -> None:
    lines = [
        _line("session_events", "e1"),
        _line("session_events", "e1"),
        _line("session_events", "e2"),
        _line("session_events", None, kind="malformed"),
        _line("session_events", None, kind="schema_changed"),
        _line("purchases", "p1"),
        _line("purchases", None, kind="invalid"),
    ]

    result = expected_silver_from_dump_lines(lines)

    assert set(result) == set(EXPECTED_TOPICS)
    assert result["session_events"].normal_records == 3
    assert result["session_events"].corrupt_records == 2
    assert result["session_events"].unique_event_ids == 2
    assert result["session_events"].event_ids_checksum == event_ids_checksum(
        ["e1", "e2"]
    )
    assert result["purchases"].normal_records == 1
    assert result["purchases"].corrupt_records == 1
    assert result["purchases"].unique_event_ids == 1
    assert result["gameplay_events"].normal_records == 0
    assert result["gameplay_events"].unique_event_ids == 0
    assert result["gameplay_events"].event_ids_checksum == hashlib.sha256(
        b""
    ).hexdigest()
