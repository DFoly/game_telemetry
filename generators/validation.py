"""Validation helpers for emitted session events and realism checks."""

from __future__ import annotations

from bisect import bisect_right
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

from .config import ScenarioConfig
from .contracts import SessionEvent
from .entities import Dimensions


def validate_session_events(
    events: Sequence[SessionEvent],
    *,
    require_complete: bool = False,
) -> list[str]:
    """Return a list of invariant violations (empty when valid)."""

    errors: list[str] = []
    seen_ids: set[str] = set()
    by_session: dict[str, list[SessionEvent]] = defaultdict(list)

    for event in events:
        if event.event_id in seen_ids:
            errors.append(f"duplicate event_id emitted: {event.event_id}")
        seen_ids.add(event.event_id)
        if event.ingest_time < event.event_time:
            errors.append(f"event {event.event_id} was ingested before it happened")
        by_session[event.payload.session_id].append(event)

    for session_id, session_events in by_session.items():
        ordered = sorted(
            session_events,
            key=lambda e: (e.event_time, e.payload.heartbeat_seq if e.event_type == "heartbeat" else 0),
        )
        logins = [e for e in ordered if e.event_type == "login"]
        logouts = [e for e in ordered if e.event_type == "logout"]
        heartbeats = [e for e in ordered if e.event_type == "heartbeat"]

        if len(logins) > 1:
            errors.append(f"session {session_id} has {len(logins)} logins")
        if len(logouts) > 1:
            errors.append(f"session {session_id} has {len(logouts)} logouts")
        if require_complete and (len(logins) != 1 or len(logouts) != 1):
            errors.append(f"session {session_id} is incomplete")

        login_time = logins[0].event_time if logins else None
        logout_time = logouts[0].event_time if logouts else None
        if login_time is not None and logout_time is not None and logout_time < login_time:
            errors.append(f"session {session_id} logged out before login")

        sequences = [e.payload.heartbeat_seq for e in heartbeats]
        if any(a >= b for a, b in zip(sequences, sequences[1:])):
            errors.append(f"session {session_id} heartbeat sequence is not strictly increasing")
        if require_complete and logins and sequences:
            if sequences != list(range(1, len(sequences) + 1)):
                errors.append(f"session {session_id} heartbeats do not start at 1 or skip a sequence")

        for event in heartbeats:
            if login_time is not None and event.event_time < login_time:
                errors.append(f"session {session_id} heartbeat before login")
            if logout_time is not None and event.event_time > logout_time:
                errors.append(f"session {session_id} heartbeat after logout")

    return errors


def _session_intervals(events: Sequence[SessionEvent]) -> list[tuple[datetime, datetime, str]]:
    logins: dict[str, tuple[datetime, str]] = {}
    logouts: dict[str, datetime] = {}
    for event in events:
        if event.event_type == "login":
            logins[event.payload.session_id] = (event.event_time, event.payload.player_id)
        elif event.event_type == "logout":
            logouts[event.payload.session_id] = event.event_time

    intervals: list[tuple[datetime, datetime, str]] = []
    for session_id, (start, player_id) in logins.items():
        end = logouts.get(session_id)
        if end is not None and end > start:
            intervals.append((start, end, player_id))
    return intervals


def ccu_by_local_hour(
    events: Sequence[SessionEvent],
    dims: Dimensions,
    *,
    timezone: str | ZoneInfo,
    region: str | None = None,
    step_minutes: int = 10,
) -> dict[int, float]:
    """Average concurrent sessions by local hour.

    Sessions need both a login and logout in the supplied events. Use a window
    with all sessions complete (or ignore boundary effects in an exploration).
    """

    zone = timezone if isinstance(timezone, ZoneInfo) else ZoneInfo(timezone)
    intervals = _session_intervals(events)
    if region is not None:
        intervals = [
            (start, end, player_id)
            for start, end, player_id in intervals
            if dims.players[player_id].region == region
        ]
    if not intervals or step_minutes <= 0:
        return {hour: 0.0 for hour in range(24)}

    starts = sorted(start for start, _, _ in intervals)
    ends = sorted(end for _, end, _ in intervals)
    earliest = starts[0]
    latest = ends[-1]
    step = timedelta(minutes=step_minutes)

    totals = {hour: 0.0 for hour in range(24)}
    counts = {hour: 0 for hour in range(24)}
    at = earliest
    while at < latest:
        active = bisect_right(starts, at) - bisect_right(ends, at)
        local_hour = at.astimezone(zone).hour
        totals[local_hour] += active
        counts[local_hour] += 1
        at += step
    return {hour: (totals[hour] / counts[hour] if counts[hour] else 0.0) for hour in range(24)}


@dataclass(frozen=True, slots=True)
class RetentionRate:
    day: int
    eligible_players: int
    retained_players: int

    @property
    def rate(self) -> float:
        return self.retained_players / self.eligible_players if self.eligible_players else 0.0


def retention_rates(
    events: Sequence[SessionEvent],
    dims: Dimensions,
    config: ScenarioConfig,
    *,
    days: Sequence[int] = (1, 7, 30),
) -> dict[int, RetentionRate]:
    """Dn return rates for players whose first observed session is in this run."""

    logins_by_player: dict[str, list[datetime]] = defaultdict(list)
    for event in events:
        if event.event_type == "login":
            logins_by_player[event.payload.player_id].append(event.event_time)

    simulation_start = config.start_time
    simulation_end = config.end_time
    retained_dates: dict[str, set[date]] = {}
    first_dates: dict[str, date] = {}
    last_full_dates: dict[str, date] = {}
    for player_id, _created_at in _new_players(dims, simulation_start):
        player = dims.players[player_id]
        zone = ZoneInfo(config.region(player.region).timezone)
        login_times = logins_by_player.get(player_id)
        if not login_times:
            continue
        dates = {value.astimezone(zone).date() for value in login_times}
        retained_dates[player_id] = dates
        first_dates[player_id] = min(dates)
        last_full_dates[player_id] = (simulation_end - timedelta(microseconds=1)).astimezone(zone).date()

    results: dict[int, RetentionRate] = {}
    for day in days:
        eligible = 0
        retained = 0
        for player_id, first_date in first_dates.items():
            if first_date + timedelta(days=day) > last_full_dates[player_id]:
                continue
            eligible += 1
            if first_date + timedelta(days=day) in retained_dates[player_id]:
                retained += 1
        results[day] = RetentionRate(day=day, eligible_players=eligible, retained_players=retained)
    return results


def _new_players(dims: Dimensions, simulation_start: datetime):
    for player_id, player in dims.players.items():
        if player.account_created_at >= simulation_start.astimezone(UTC):
            yield player_id, player.account_created_at
