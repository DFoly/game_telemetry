"""Duration and ISO-8601 UTC timestamp parsing for Spark job arguments."""

from __future__ import annotations

import re
from datetime import UTC, datetime

_DURATION_PATTERN = re.compile(
    r"^\s*(\d+(?:\.\d+)?)\s*"
    r"(milliseconds?|ms|seconds?|s|minutes?|m|hours?|h|days?|d)?\s*$",
    re.IGNORECASE,
)
_UNIT_SECONDS = {
    "millisecond": 0.001,
    "milliseconds": 0.001,
    "ms": 0.001,
    "second": 1.0,
    "seconds": 1.0,
    "s": 1.0,
    "minute": 60.0,
    "minutes": 60.0,
    "m": 60.0,
    "hour": 3600.0,
    "hours": 3600.0,
    "h": 3600.0,
    "day": 86400.0,
    "days": 86400.0,
    "d": 86400.0,
}


def parse_duration_seconds(value: str) -> int:
    """Parse a human duration such as ``2 hours`` or ``30m`` into seconds."""

    match = _DURATION_PATTERN.match(value)
    if match is None:
        raise ValueError(
            f"invalid duration {value!r}; use for example '2 hours' or "
            "'30 minutes'"
        )
    amount = float(match.group(1))
    unit = (match.group(2) or "seconds").lower()
    seconds = int(round(amount * _UNIT_SECONDS[unit]))
    if seconds < 0:
        raise ValueError("duration must not be negative")
    return seconds


def parse_iso_utc(value: str) -> datetime:
    """Parse an ISO-8601 timestamp with a timezone offset into UTC."""

    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (TypeError, ValueError) as exc:
        raise ValueError(f"invalid ISO-8601 timestamp: {value!r}") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("timestamps must include a timezone offset")
    return parsed.astimezone(UTC)
