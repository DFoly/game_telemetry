"""Simulation clock, event scheduling and wall-clock pacing."""

from __future__ import annotations

import heapq
import itertools
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime

Callback = Callable[[], None]


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("scheduled times must be timezone-aware")
    return value.astimezone(UTC)


class Scheduler:
    """A min-heap of callbacks ordered by simulated time, then insertion order."""

    def __init__(self) -> None:
        self._heap: list[tuple[datetime, int, Callback]] = []
        self._order = itertools.count()

    def schedule(self, at: datetime, callback: Callback) -> None:
        heapq.heappush(self._heap, (_utc(at), next(self._order), callback))

    def __bool__(self) -> bool:
        return bool(self._heap)

    def peek_time(self) -> datetime:
        if not self._heap:
            raise IndexError("scheduler is empty")
        return self._heap[0][0]

    def pop(self) -> tuple[datetime, Callback]:
        at, _, callback = heapq.heappop(self._heap)
        return at, callback


@dataclass(slots=True)
class SimulationClock:
    now: datetime

    def advance_to(self, at: datetime) -> None:
        target = _utc(at)
        if target < self.now:
            raise ValueError(f"clock cannot move backwards: {target} < {self.now}")
        self.now = target


class Pacer:
    """Sleep between actions when running at wall-clock speed.

    ``speed == 0`` means as fast as possible. Warm-up actions always run without
    sleeping; live pacing begins at ``publish_start``.
    """

    def __init__(self, publish_start: datetime, speed: float) -> None:
        if speed < 0:
            raise ValueError("speed must be >= 0 (0 means as fast as possible)")
        self.publish_start = _utc(publish_start)
        self.speed = speed
        self._wall_origin: float | None = None

    def wait_until(self, at: datetime) -> None:
        if self.speed == 0:
            return
        if at < self.publish_start:
            return
        if self._wall_origin is None:
            self._wall_origin = time.monotonic()
        target = self._wall_origin + (at - self.publish_start).total_seconds() / self.speed
        delay = target - time.monotonic()
        if delay > 0:
            time.sleep(delay)
