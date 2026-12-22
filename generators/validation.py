"""Validation helpers for emitted session events and realism checks."""

from __future__ import annotations

from bisect import bisect_right
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
import json
import math
from typing import TypeVar
from zoneinfo import ZoneInfo

from .config import ScenarioConfig
from .contracts import (
    GameplayEvent,
    MatchEvent,
    PlayerReportEvent,
    PurchaseEvent,
    ServerMetricsEvent,
    SessionEvent,
    parse_event,
)
from .entities import Dimensions
from .sinks import Record

EventT = TypeVar("EventT")


def _unique_events(
    events: Sequence[EventT],
    *,
    allow_duplicates: bool,
    errors: list[str],
) -> list[EventT]:
    seen_ids: set[str] = set()
    unique: list[EventT] = []
    for event in events:
        event_id = getattr(event, "event_id")
        if event_id in seen_ids:
            if not allow_duplicates:
                errors.append(f"duplicate event_id emitted: {event_id}")
            continue
        seen_ids.add(event_id)
        unique.append(event)
    return unique


def validate_session_events(
    events: Sequence[SessionEvent],
    *,
    require_complete: bool = False,
    allow_duplicates: bool = False,
) -> list[str]:
    """Return a list of invariant violations (empty when valid)."""

    errors: list[str] = []
    events = _unique_events(
        events, allow_duplicates=allow_duplicates, errors=errors
    )
    by_session: dict[str, list[SessionEvent]] = defaultdict(list)

    for event in events:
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


def _mode_team_sizes(dims: Dimensions | None) -> dict[str, int]:
    if dims is None:
        return {}
    return {mode.mode: mode.max_team_size for mode in dims.modes}


def validate_match_events(
    events: Sequence[MatchEvent],
    dims: Dimensions | None = None,
    *,
    require_complete: bool = False,
    allow_duplicates: bool = False,
) -> list[str]:
    """Return matchmaking invariant violations (empty when valid).

    Without ``require_complete``, a match or queue ticket can be partially
    visible when the publishing window clips events at its start or end.
    """

    errors: list[str] = []
    events = _unique_events(
        events, allow_duplicates=allow_duplicates, errors=errors
    )
    queue_joined_by_ticket: dict[str, MatchEvent] = {}
    found_by_ticket: dict[str, list[MatchEvent]] = defaultdict(list)

    for event in events:
        if event.ingest_time < event.event_time:
            errors.append(f"event {event.event_id} was ingested before it happened")
        if event.event_type == "queue_joined":
            ticket_id = event.payload.queue_ticket_id
            if ticket_id in queue_joined_by_ticket:
                errors.append(f"queue ticket {ticket_id} joined more than once")
            queue_joined_by_ticket[ticket_id] = event
        elif event.event_type == "match_found":
            found_by_ticket[event.payload.queue_ticket_id].append(event)

    for ticket_id, founds in found_by_ticket.items():
        if len(founds) > 1:
            errors.append(f"queue ticket {ticket_id} matched {len(founds)} times")
        for found in founds:
            joined = queue_joined_by_ticket.get(ticket_id)
            if joined is None:
                if require_complete:
                    errors.append(f"queue ticket {ticket_id} matched without queue_joined")
                continue
            if joined.payload.player_id != found.payload.player_id:
                errors.append(f"queue ticket {ticket_id} changed player")
            if found.event_time < joined.event_time:
                errors.append(f"queue ticket {ticket_id} matched before joining")
            for field in ("session_id", "game_id", "mode", "region", "ranked"):
                if getattr(joined.payload, field) != getattr(found.payload, field):
                    errors.append(f"queue ticket {ticket_id} changed {field}")
            expected_ms = round((found.event_time - joined.event_time).total_seconds() * 1000)
            if abs(found.payload.queue_time_ms - expected_ms) > 1:
                errors.append(f"queue ticket {ticket_id} has inconsistent queue_time_ms")

    team_sizes = _mode_team_sizes(dims)
    by_match: dict[str, list[MatchEvent]] = defaultdict(list)
    for event in events:
        if event.event_type in ("match_found", "match_started", "match_ended"):
            by_match[event.payload.match_id].append(event)

    for match_id, match_events in by_match.items():
        stages: dict[str, list[MatchEvent]] = {
            "match_found": [],
            "match_started": [],
            "match_ended": [],
        }
        for event in match_events:
            stages[event.event_type].append(event)

        first = match_events[0].payload
        for event in match_events[1:]:
            for field in ("game_id", "mode", "region", "ranked", "server_id"):
                if getattr(event.payload, field) != getattr(first, field):
                    errors.append(f"match {match_id} changed {field}")
                    break

        player_times: dict[str, dict[str, datetime]] = defaultdict(dict)
        player_teams: dict[str, set[str]] = defaultdict(set)
        for stage, stage_events in stages.items():
            per_player: dict[str, MatchEvent] = {}
            for event in stage_events:
                player_id = event.payload.player_id
                if player_id in per_player:
                    errors.append(f"match {match_id} has duplicate {stage} for {player_id}")
                per_player[player_id] = event
                player_times[player_id][stage] = event.event_time
            if stage != "match_found":
                for event in stage_events:
                    player_teams[event.payload.player_id].add(event.payload.team_id)

        for player_id, times in player_times.items():
            found = times.get("match_found")
            started = times.get("match_started")
            ended = times.get("match_ended")
            if found and started and started < found:
                errors.append(f"match {match_id} started before found for {player_id}")
            if started and ended and ended < started:
                errors.append(f"match {match_id} ended before started for {player_id}")
            if found and ended and ended < found:
                errors.append(f"match {match_id} ended before found for {player_id}")
            if len(player_teams.get(player_id, set())) > 1:
                errors.append(f"match {match_id} changed team for {player_id}")

        max_team_size = team_sizes.get(first.mode)
        if dims is not None and max_team_size is None:
            errors.append(f"match {match_id} has unknown mode {first.mode}")
        if max_team_size is not None:
            expected_players = 2 * max_team_size
            for stage, stage_events in stages.items():
                count = len(stage_events)
                if count > expected_players:
                    errors.append(
                        f"match {match_id} has {count} {stage} players, expected {expected_players}"
                    )
                elif count not in (0, expected_players) and require_complete:
                    errors.append(
                        f"match {match_id} has {count} {stage} players, expected {expected_players}"
                    )
                elif count == expected_players and stage != "match_found":
                    teams: dict[str, int] = defaultdict(int)
                    for event in stage_events:
                        teams[event.payload.team_id] += 1
                    if len(teams) != 2 or set(teams.values()) != {max_team_size}:
                        errors.append(f"match {match_id} has unbalanced teams at {stage}")

            complete_stages = {
                stage: {event.payload.player_id for event in stage_events}
                for stage, stage_events in stages.items()
                if len(stage_events) == expected_players
            }
            if require_complete and len(complete_stages) != 3:
                errors.append(f"match {match_id} is incomplete")
            if len(complete_stages) > 1:
                player_sets = list(complete_stages.values())
                if any(player_set != player_sets[0] for player_set in player_sets[1:]):
                    errors.append(f"match {match_id} changes its player set between stages")

    # A player cannot be in two matches at once. An unmatched end is treated as
    # still active for overlap checks.
    intervals: dict[str, list[tuple[datetime, datetime | None]]] = defaultdict(list)
    for match_id, match_events in by_match.items():
        players = {event.payload.player_id for event in match_events}
        start_times = [
            event.event_time
            for event in match_events
            if event.event_type in ("match_found", "match_started")
        ]
        end_times = [
            event.event_time for event in match_events if event.event_type == "match_ended"
        ]
        if not start_times:
            continue
        start_time = min(start_times)
        end_time = max(end_times) if end_times else None
        for player_id in players:
            intervals[player_id].append((start_time, end_time))

    for player_id, player_intervals in intervals.items():
        ordered = sorted(
            player_intervals, key=lambda interval: (interval[0], interval[1] is None)
        )
        for (_, previous_end), (next_start, _) in zip(ordered, ordered[1:]):
            if previous_end is None or next_start < previous_end:
                errors.append(f"player {player_id} overlaps multiple matches")

    # A player should not queue while already playing a match.
    active_intervals_by_player = {
        player_id: sorted(
            player_intervals, key=lambda interval: (interval[0], interval[1] is None)
        )
        for player_id, player_intervals in intervals.items()
    }
    for event in events:
        if event.event_type != "queue_joined":
            continue
        player_id = event.payload.player_id
        for start_time, end_time in active_intervals_by_player.get(player_id, []):
            if start_time <= event.event_time and (
                end_time is None or event.event_time < end_time
            ):
                errors.append(f"player {player_id} queued during a match")
                break

    return errors


def validate_server_metrics(
    events: Sequence[ServerMetricsEvent],
    dims: Dimensions | None = None,
    *,
    allow_duplicates: bool = False,
) -> list[str]:
    """Return server metric invariant violations (empty when valid)."""

    errors: list[str] = []
    events = _unique_events(
        events, allow_duplicates=allow_duplicates, errors=errors
    )
    events = sorted(events, key=lambda event: (event.event_time, event.event_id))
    last_time: dict[str, datetime] = {}
    servers = {server.server_id: server for server in dims.servers} if dims else {}

    for event in events:
        if event.ingest_time < event.event_time:
            errors.append(f"event {event.event_id} was ingested before it happened")
        payload = event.payload
        previous = last_time.get(payload.server_id)
        if previous is not None and event.event_time <= previous:
            errors.append(
                f"server {payload.server_id} has non-increasing metric snapshots"
            )
        last_time[payload.server_id] = event.event_time
        if dims is not None:
            server = servers.get(payload.server_id)
            if server is None:
                errors.append(f"metrics reference unknown server {payload.server_id}")
            else:
                if payload.region != server.region:
                    errors.append(f"server {payload.server_id} has wrong region")
                if payload.capacity != server.capacity:
                    errors.append(f"server {payload.server_id} has wrong capacity")
        if payload.player_count > payload.capacity:
            errors.append(
                f"server {payload.server_id} player_count exceeds capacity"
            )
        if payload.player_count < 2 * payload.active_matches:
            errors.append(
                f"server {payload.server_id} has too few players for active matches"
            )
        if (payload.player_count == 0) != (payload.active_matches == 0):
            errors.append(
                f"server {payload.server_id} player_count and active_matches disagree"
            )
    return errors


def validate_server_occupancy(
    match_events: Sequence[MatchEvent],
    metric_events: Sequence[ServerMetricsEvent],
    *,
    start: datetime | None = None,
    end: datetime | None = None,
    allow_duplicates: bool = False,
) -> list[str]:
    """Check metric snapshots against server occupancy rebuilt from match events.

    The match events must cover matches active during the checked window (for
    example, a run with no warm-up and a window ending before ingest clipping).
    """

    errors: list[str] = []
    match_events = _unique_events(
        match_events, allow_duplicates=allow_duplicates, errors=errors
    )
    metric_events = _unique_events(
        metric_events, allow_duplicates=allow_duplicates, errors=errors
    )
    started_by_match: dict[str, list[MatchEvent]] = defaultdict(list)
    ended_by_match: dict[str, list[MatchEvent]] = defaultdict(list)
    for event in match_events:
        if event.event_type == "match_started":
            started_by_match[event.payload.match_id].append(event)
        elif event.event_type == "match_ended":
            ended_by_match[event.payload.match_id].append(event)

    player_deltas: dict[str, list[tuple[datetime, int]]] = defaultdict(list)
    match_deltas: dict[str, list[tuple[datetime, int]]] = defaultdict(list)
    for match_id, started in started_by_match.items():
        server_id = started[0].payload.server_id
        start_time = min(event.event_time for event in started)
        players = len(started)
        player_deltas[server_id].append((start_time, players))
        match_deltas[server_id].append((start_time, 1))
        ended = ended_by_match.get(match_id)
        if ended:
            end_time = min(event.event_time for event in ended)
            player_deltas[server_id].append((end_time, -players))
            match_deltas[server_id].append((end_time, -1))

    for deltas in (*player_deltas.values(), *match_deltas.values()):
        deltas.sort(key=lambda item: item[0])

    indices: dict[tuple[str, str], int] = defaultdict(int)
    occupancy: dict[tuple[str, str], int] = defaultdict(int)
    for event in sorted(metric_events, key=lambda item: item.event_time):
        if start is not None and event.event_time < start:
            continue
        if end is not None and event.event_time > end:
            continue
        server_id = event.payload.server_id
        for kind, delta_map in (("players", player_deltas), ("matches", match_deltas)):
            deltas = delta_map.get(server_id, [])
            index = indices[(server_id, kind)]
            while index < len(deltas) and deltas[index][0] <= event.event_time:
                occupancy[(server_id, kind)] += deltas[index][1]
                index += 1
            indices[(server_id, kind)] = index
        expected_players = occupancy[(server_id, "players")]
        expected_matches = occupancy[(server_id, "matches")]
        if event.payload.player_count != expected_players:
            errors.append(
                f"server {server_id} at {event.event_time.isoformat()} reports "
                f"{event.payload.player_count} players, expected {expected_players}"
            )
        if event.payload.active_matches != expected_matches:
            errors.append(
                f"server {server_id} at {event.event_time.isoformat()} reports "
                f"{event.payload.active_matches} matches, expected {expected_matches}"
            )
    return errors


def validate_server_capacity(
    match_events: Sequence[MatchEvent],
    dims: Dimensions,
    *,
    allow_duplicates: bool = False,
) -> list[str]:
    """Check reserved plus active match slots never exceed server capacity."""

    errors: list[str] = []
    match_events = _unique_events(
        match_events, allow_duplicates=allow_duplicates, errors=errors
    )
    servers = {server.server_id: server for server in dims.servers}
    found_by_match: dict[str, list[MatchEvent]] = defaultdict(list)
    ended_by_match: dict[str, list[MatchEvent]] = defaultdict(list)
    for event in match_events:
        if event.event_type == "match_found":
            found_by_match[event.payload.match_id].append(event)
        elif event.event_type == "match_ended":
            ended_by_match[event.payload.match_id].append(event)

    deltas_by_server: dict[str, list[tuple[datetime, int]]] = defaultdict(list)
    for match_id, found in found_by_match.items():
        server_id = found[0].payload.server_id
        players = len(found)
        deltas_by_server[server_id].append(
            (min(event.event_time for event in found), players)
        )
        ended = ended_by_match.get(match_id)
        if ended:
            deltas_by_server[server_id].append(
                (min(event.event_time for event in ended), -players)
            )

    for server_id, deltas in deltas_by_server.items():
        server = servers.get(server_id)
        if server is None:
            errors.append(f"match assigned to unknown server {server_id}")
            continue
        deltas.sort(key=lambda item: item[0])
        occupied = 0
        index = 0
        while index < len(deltas):
            at = deltas[index][0]
            delta = 0
            while index < len(deltas) and deltas[index][0] == at:
                delta += deltas[index][1]
                index += 1
            occupied += delta
            if occupied > server.capacity:
                errors.append(
                    f"server {server_id} has {occupied} occupied slots at "
                    f"{at.isoformat()}, capacity {server.capacity}"
                )
    return errors


@dataclass(frozen=True, slots=True)
class QueueTimeSummary:
    count: int
    p50_ms: float
    p95_ms: float
    max_ms: int


def _percentile(values: Sequence[int], quantile: float) -> float:
    if not values:
        return 0.0
    position = (len(values) - 1) * quantile
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return float(values[lower])
    weight = position - lower
    return float(values[lower] * (1.0 - weight) + values[upper] * weight)


def queue_time_summary(events: Sequence[MatchEvent]) -> QueueTimeSummary:
    """Summarise queue_time_ms from match_found events."""

    waits = sorted(
        event.payload.queue_time_ms
        for event in events
        if event.event_type == "match_found"
    )
    if not waits:
        return QueueTimeSummary(count=0, p50_ms=0.0, p95_ms=0.0, max_ms=0)
    return QueueTimeSummary(
        count=len(waits),
        p50_ms=_percentile(waits, 0.5),
        p95_ms=_percentile(waits, 0.95),
        max_ms=waits[-1],
    )


def validate_gameplay_events(
    events: Sequence[GameplayEvent],
    match_events: Sequence[MatchEvent],
    dims: Dimensions | None = None,
    *,
    config: ScenarioConfig | None = None,
    require_complete: bool = False,
    allow_duplicates: bool = False,
) -> list[str]:
    """Return gameplay invariant violations (empty when valid).

    Without ``require_complete``, matched event groups can be partially visible
    when the publishing window or ingest clipping removes some events.
    """

    errors: list[str] = []
    events = _unique_events(
        events, allow_duplicates=allow_duplicates, errors=errors
    )
    valid_weapons = (
        {item.name for item in config.gameplay.weapon_weights} if config else None
    )
    valid_items = (
        {item.name for item in config.gameplay.item_weights} if config else None
    )
    expected_players_by_mode = (
        {mode.mode: 2 * mode.max_team_size for mode in dims.modes} if dims else {}
    )

    started_players: dict[str, dict[str, object]] = defaultdict(dict)
    start_times: dict[str, datetime] = {}
    end_times: dict[str, datetime] = {}
    ended_events: dict[str, list[MatchEvent]] = defaultdict(list)
    for match_event in match_events:
        if match_event.event_type == "match_started":
            match_id = match_event.payload.match_id
            started_players[match_id][match_event.payload.player_id] = match_event.payload
            start_times[match_id] = min(
                start_times.get(match_id, match_event.event_time), match_event.event_time
            )
        elif match_event.event_type == "match_ended":
            match_id = match_event.payload.match_id
            end_times[match_id] = min(
                end_times.get(match_id, match_event.event_time), match_event.event_time
            )
            ended_events[match_id].append(match_event)

    damage_by_engagement: dict[tuple[str, str], GameplayEvent] = {}
    kill_by_engagement: dict[tuple[str, str], GameplayEvent] = {}
    death_by_engagement: dict[tuple[str, str], GameplayEvent] = {}

    for event in events:
        if event.ingest_time < event.event_time:
            errors.append(f"event {event.event_id} was ingested before it happened")
        payload = event.payload
        match_id = payload.match_id
        if dims is not None and payload.player_id not in dims.players:
            errors.append(f"gameplay references unknown player {payload.player_id}")
        if event.event_type in ("damage", "kill", "death"):
            if valid_weapons is not None and payload.weapon not in valid_weapons:
                errors.append(
                    f"gameplay event {event.event_id} uses unknown weapon {payload.weapon}"
                )
        elif event.event_type == "item_use":
            if valid_items is not None and payload.item not in valid_items:
                errors.append(
                    f"gameplay event {event.event_id} uses unknown item {payload.item}"
                )

        players_in_match = started_players.get(match_id)
        if players_in_match is not None:
            expected_players = expected_players_by_mode.get(payload.mode)
            partial_match = not require_complete and (
                match_id not in end_times
                or (
                    expected_players is not None
                    and len(players_in_match) < expected_players
                )
            )
            started = players_in_match.get(payload.player_id)
            if started is None:
                if not partial_match:
                    errors.append(
                        f"gameplay for {payload.player_id} outside match {match_id}"
                    )
            else:
                for field in (
                    "session_id",
                    "team_id",
                    "game_id",
                    "mode",
                    "region",
                    "server_id",
                ):
                    if getattr(payload, field) != getattr(started, field):
                        errors.append(
                            f"gameplay for {payload.player_id} in match {match_id} changed {field}"
                        )
            start_time = start_times[match_id]
            if event.event_time < start_time:
                errors.append(
                    f"gameplay event {event.event_id} happened before match {match_id} started"
                )
            end_time = end_times.get(match_id)
            if end_time is not None and event.event_time > end_time:
                errors.append(
                    f"gameplay event {event.event_id} happened after match {match_id} ended"
                )

            if event.event_type in ("damage", "kill", "death"):
                engagement_id = payload.engagement_id
                key = (match_id, engagement_id)
                if event.event_type == "damage":
                    if key in damage_by_engagement:
                        errors.append(
                            f"duplicate damage for engagement {engagement_id}"
                        )
                    damage_by_engagement[key] = event
                    if payload.target_id == payload.player_id:
                        errors.append(
                            f"engagement {engagement_id} targets the same player"
                        )
                    target = players_in_match.get(payload.target_id)
                    if target is None:
                        if not partial_match:
                            errors.append(
                                f"engagement {engagement_id} targets unknown match player"
                            )
                    elif started is not None and getattr(target, "team_id") == getattr(
                        started, "team_id"
                    ):
                        errors.append(
                            f"engagement {engagement_id} targets a teammate"
                        )
                elif event.event_type == "kill":
                    if key in kill_by_engagement:
                        errors.append(f"duplicate kill for engagement {engagement_id}")
                    kill_by_engagement[key] = event
                    if payload.victim_id == payload.player_id:
                        errors.append(
                            f"engagement {engagement_id} kills the same player"
                        )
                    victim = players_in_match.get(payload.victim_id)
                    if victim is None:
                        if not partial_match:
                            errors.append(
                                f"engagement {engagement_id} kills unknown match player"
                            )
                    elif started is not None and getattr(victim, "team_id") == getattr(
                        started, "team_id"
                    ):
                        errors.append(f"engagement {engagement_id} kills a teammate")
                else:
                    if key in death_by_engagement:
                        errors.append(
                            f"duplicate death for engagement {engagement_id}"
                        )
                    death_by_engagement[key] = event
                    if payload.killer_id == payload.player_id:
                        errors.append(
                            f"engagement {engagement_id} has self as killer"
                        )
                    killer = players_in_match.get(payload.killer_id)
                    if killer is None:
                        if not partial_match:
                            errors.append(
                                f"engagement {engagement_id} has unknown killer"
                            )
                    elif started is not None and getattr(killer, "team_id") == getattr(
                        started, "team_id"
                    ):
                        errors.append(
                            f"engagement {engagement_id} has teammate as killer"
                        )

    for key, kill in kill_by_engagement.items():
        match_id, engagement_id = key
        death = death_by_engagement.get(key)
        if death is None:
            if require_complete:
                errors.append(f"kill in engagement {engagement_id} has no death")
        else:
            if death.payload.player_id != kill.payload.victim_id:
                errors.append(f"engagement {engagement_id} death victim mismatch")
            if death.payload.killer_id != kill.payload.player_id:
                errors.append(f"engagement {engagement_id} death killer mismatch")
            for field in ("weapon", "headshot"):
                if getattr(death.payload, field) != getattr(kill.payload, field):
                    errors.append(f"engagement {engagement_id} death changed {field}")
            if death.event_time != kill.event_time:
                errors.append(f"engagement {engagement_id} death changed event_time")
        damage = damage_by_engagement.get(key)
        if damage is None:
            if require_complete:
                errors.append(f"kill in engagement {engagement_id} has no damage")
        else:
            if damage.payload.player_id != kill.payload.player_id:
                errors.append(f"engagement {engagement_id} damage attacker mismatch")
            if damage.payload.target_id != kill.payload.victim_id:
                errors.append(f"engagement {engagement_id} damage victim mismatch")
            for field in (
                "weapon",
                "headshot",
                "shots_fired",
                "shots_hit",
                "reaction_time_ms",
                "pre_aimed",
            ):
                if getattr(damage.payload, field) != getattr(kill.payload, field):
                    errors.append(
                        f"engagement {engagement_id} changed {field} between damage and kill"
                    )
            if damage.event_time != kill.event_time:
                errors.append(
                    f"engagement {engagement_id} changed event_time between damage and kill"
                )

    if require_complete:
        for key in death_by_engagement:
            if key not in kill_by_engagement:
                errors.append(
                    f"death in engagement {key[1]} has no matching kill"
                )

    score_by_player: dict[tuple[str, str], list[GameplayEvent]] = defaultdict(list)
    for event in events:
        if event.event_type == "score":
            score_by_player[(event.payload.match_id, event.payload.player_id)].append(
                event
            )

    team_scores: dict[tuple[str, str], int] = defaultdict(int)
    for (match_id, player_id), score_events in score_by_player.items():
        ordered = sorted(
            score_events, key=lambda item: (item.event_time, item.payload.score_after)
        )
        previous = 0
        for event in ordered:
            expected_minimum = previous + event.payload.points
            if event.payload.score_after < expected_minimum:
                errors.append(
                    f"score_after decreased for {player_id} in match {match_id}"
                )
            elif event.payload.score_after > expected_minimum and require_complete:
                errors.append(
                    f"score_after skipped for {player_id} in match {match_id}"
                )
            previous = event.payload.score_after
            team_scores[(match_id, event.payload.team_id)] += event.payload.points

    if require_complete:
        for match_id, ended in ended_events.items():
            if match_id not in started_players:
                continue
            winners = {event.payload.team_id for event in ended if event.payload.won}
            losers = {event.payload.team_id for event in ended if not event.payload.won}
            if len(winners) != 1 or len(losers) != 1:
                errors.append(f"match {match_id} has inconsistent winners")
                continue
            winner = next(iter(winners))
            loser = next(iter(losers))
            if team_scores[(match_id, winner)] < team_scores[(match_id, loser)]:
                errors.append(
                    f"match {match_id} winner has lower gameplay score"
                )

    return errors


@dataclass(slots=True)
class GameplayFeatures:
    player_id: str
    damage_events: int = 0
    shots_fired: int = 0
    shots_hit: int = 0
    kills: int = 0
    deaths: int = 0
    headshots: int = 0
    pre_aimed: int = 0
    reaction_time_total_ms: int = 0

    @property
    def accuracy(self) -> float:
        return self.shots_hit / self.shots_fired if self.shots_fired else 0.0

    @property
    def headshot_rate(self) -> float:
        return self.headshots / self.kills if self.kills else 0.0

    @property
    def pre_aim_rate(self) -> float:
        return self.pre_aimed / self.damage_events if self.damage_events else 0.0

    @property
    def mean_reaction_ms(self) -> float:
        return (
            self.reaction_time_total_ms / self.damage_events
            if self.damage_events
            else 0.0
        )


def gameplay_player_features(
    events: Sequence[GameplayEvent],
) -> dict[str, GameplayFeatures]:
    """Aggregate observable gameplay telemetry per player for evaluation."""

    features: dict[str, GameplayFeatures] = {}
    for event in events:
        player_id = event.payload.player_id
        summary = features.setdefault(player_id, GameplayFeatures(player_id=player_id))
        if event.event_type == "damage":
            summary.damage_events += 1
            summary.shots_fired += event.payload.shots_fired
            summary.shots_hit += event.payload.shots_hit
            summary.pre_aimed += int(event.payload.pre_aimed)
            summary.reaction_time_total_ms += event.payload.reaction_time_ms
        elif event.event_type == "kill":
            summary.kills += 1
            summary.headshots += int(event.payload.headshot)
        elif event.event_type == "death":
            summary.deaths += 1
    return features


def validate_purchase_events(
    events: Sequence[PurchaseEvent],
    session_events: Sequence[SessionEvent] | None = None,
    dims: Dimensions | None = None,
    *,
    config: ScenarioConfig | None = None,
    require_complete: bool = False,
    allow_duplicates: bool = False,
) -> list[str]:
    """Return purchase/refund invariant violations (empty when valid)."""

    errors: list[str] = []
    events = _unique_events(
        events, allow_duplicates=allow_duplicates, errors=errors
    )
    purchases: dict[str, PurchaseEvent] = {}
    refunds: dict[str, PurchaseEvent] = {}

    session_windows: dict[str, tuple[datetime | None, datetime | None]] = {}
    if session_events is not None:
        logins: dict[str, datetime] = {}
        logouts: dict[str, datetime] = {}
        for session_event in session_events:
            if session_event.event_type == "login":
                logins[session_event.payload.session_id] = session_event.event_time
            elif session_event.event_type == "logout":
                logouts[session_event.payload.session_id] = session_event.event_time
        for session_id in set(logins) | set(logouts):
            session_windows[session_id] = (logins.get(session_id), logouts.get(session_id))

    skus = {sku.sku: sku for sku in config.purchases.skus} if config else None
    known_currencies = (
        {config.purchases.default_currency, *config.purchases.currency_by_region.values()}
        if config
        else None
    )

    for event in events:
        if event.ingest_time < event.event_time:
            errors.append(f"event {event.event_id} was ingested before it happened")
        payload = event.payload
        if dims is not None and payload.player_id not in dims.players:
            errors.append(f"purchase references unknown player {payload.player_id}")
        if config is not None and skus is not None:
            sku = skus.get(payload.sku)
            if sku is None:
                errors.append(f"purchase uses unknown sku {payload.sku}")
            else:
                if payload.product_type != sku.product_type:
                    errors.append(
                        f"purchase {payload.transaction_id} has wrong product_type"
                    )
                if not (
                    sku.min_price_cents <= payload.amount_cents <= sku.max_price_cents
                ):
                    errors.append(
                        f"purchase {payload.transaction_id} amount outside sku range"
                    )
        if known_currencies is not None and payload.currency not in known_currencies:
            errors.append(
                f"purchase {payload.transaction_id} has unknown currency {payload.currency}"
            )

        if event.event_type == "purchase":
            if payload.transaction_id in purchases:
                errors.append(
                    f"transaction {payload.transaction_id} purchased more than once"
                )
            purchases[payload.transaction_id] = event
            window = session_windows.get(payload.session_id)
            if window is not None:
                login_time, logout_time = window
                if login_time is not None and event.event_time < login_time:
                    errors.append(
                        f"purchase {payload.transaction_id} before session login"
                    )
                if logout_time is not None and event.event_time > logout_time:
                    errors.append(
                        f"purchase {payload.transaction_id} after session logout"
                    )
        else:
            if payload.transaction_id in refunds:
                errors.append(
                    f"transaction {payload.transaction_id} refunded more than once"
                )
            refunds[payload.transaction_id] = event

    for transaction_id, refund in refunds.items():
        purchase = purchases.get(transaction_id)
        if purchase is None:
            if require_complete:
                errors.append(
                    f"refund for transaction {transaction_id} has no purchase"
                )
            continue
        if refund.event_time < purchase.event_time:
            errors.append(
                f"refund for transaction {transaction_id} happened before purchase"
            )
        for field in (
            "player_id",
            "session_id",
            "sku",
            "product_type",
            "quantity",
            "amount_cents",
            "currency",
            "region",
            "platform",
        ):
            if getattr(refund.payload, field) != getattr(purchase.payload, field):
                errors.append(
                    f"refund for transaction {transaction_id} changed {field}"
                )
    return errors


def validate_report_events(
    events: Sequence[PlayerReportEvent],
    match_events: Sequence[MatchEvent],
    dims: Dimensions | None = None,
    *,
    config: ScenarioConfig | None = None,
    require_complete: bool = False,
    allow_duplicates: bool = False,
) -> list[str]:
    """Return report invariant violations (empty when valid)."""

    errors: list[str] = []
    events = _unique_events(
        events, allow_duplicates=allow_duplicates, errors=errors
    )
    started_players: dict[str, dict[str, object]] = defaultdict(dict)
    match_meta: dict[str, object] = {}
    end_times: dict[str, datetime] = {}
    for match_event in match_events:
        if match_event.event_type == "match_started":
            match_id = match_event.payload.match_id
            started_players[match_id][match_event.payload.player_id] = (
                match_event.payload
            )
            match_meta.setdefault(match_id, match_event.payload)
        elif match_event.event_type == "match_ended":
            match_id = match_event.payload.match_id
            end_times[match_id] = min(
                end_times.get(match_id, match_event.event_time),
                match_event.event_time,
            )
    if dims is not None:
        expected_players_by_mode = {
            mode.mode: 2 * mode.max_team_size for mode in dims.modes
        }
    elif config is not None:
        expected_players_by_mode = {
            mode.mode: 2 * mode.max_team_size for mode in config.modes
        }
    else:
        expected_players_by_mode = {}

    allowed_reasons = (
        {
            item.name
            for item in (
                *config.reports.reason_weights,
                *config.reports.cheater_reason_weights,
            )
        }
        if config
        else None
    )

    for event in events:
        if event.ingest_time < event.event_time:
            errors.append(f"event {event.event_id} was ingested before it happened")
        payload = event.payload
        if dims is not None:
            if payload.reporter_id not in dims.players:
                errors.append(f"report has unknown reporter {payload.reporter_id}")
            if payload.target_id not in dims.players:
                errors.append(f"report has unknown target {payload.target_id}")
        if payload.reporter_id == payload.target_id:
            errors.append(f"report {event.event_id} targets the reporter")
        if allowed_reasons is not None and payload.reason not in allowed_reasons:
            errors.append(f"report {event.event_id} has unknown reason {payload.reason}")

        players_in_match = started_players.get(payload.match_id)
        if players_in_match is None:
            if require_complete:
                errors.append(
                    f"report {event.event_id} references incomplete match {payload.match_id}"
                )
            continue
        end_time = end_times.get(payload.match_id)
        expected_players = expected_players_by_mode.get(payload.mode)
        partial_match = not require_complete and (
            end_time is None
            or (
                expected_players is not None
                and len(players_in_match) < expected_players
            )
        )
        reporter = players_in_match.get(payload.reporter_id)
        target = players_in_match.get(payload.target_id)
        if reporter is None and not partial_match:
            errors.append(
                f"report {event.event_id} reporter outside match {payload.match_id}"
            )
        if target is None and not partial_match:
            errors.append(
                f"report {event.event_id} target outside match {payload.match_id}"
            )
        if reporter is not None and target is not None:
            if getattr(reporter, "team_id") == getattr(target, "team_id"):
                errors.append(
                    f"report {event.event_id} targets a teammate"
                )
        meta = match_meta.get(payload.match_id)
        if meta is not None:
            for field in ("game_id", "mode", "region"):
                if getattr(payload, field) != getattr(meta, field):
                    errors.append(
                        f"report {event.event_id} changed {field} for match {payload.match_id}"
                    )
        if end_time is not None and event.event_time < end_time:
            errors.append(
                f"report {event.event_id} happened before match {payload.match_id} ended"
            )
    return errors


@dataclass(frozen=True, slots=True)
class DeliveryNoiseSummary:
    total: int
    normal: int
    duplicates: int
    malformed: int
    schema_changed: int
    late: int


def delivery_noise_summary(
    records: Sequence[Record],
    config: ScenarioConfig | None = None,
) -> DeliveryNoiseSummary:
    """Count wire-level delivery noise categories in published records."""

    normal = duplicates = malformed = schema_changed = late = 0
    for record in records:
        if record.duplicate:
            duplicates += 1
        if record.noise_kind == "normal":
            normal += 1
        elif record.noise_kind == "malformed":
            malformed += 1
        elif record.noise_kind == "schema_changed":
            schema_changed += 1
        if config is not None:
            delay_ms = (
                record.event.ingest_time - record.event.event_time
            ).total_seconds() * 1000
            threshold = (
                config.delivery.max_ingest_delay_ms
                + config.delivery.clock_skew_max_ms
                + 1
            )
            if delay_ms > threshold:
                late += 1
    return DeliveryNoiseSummary(
        total=len(records),
        normal=normal,
        duplicates=duplicates,
        malformed=malformed,
        schema_changed=schema_changed,
        late=late,
    )


def validate_delivery_noise(
    records: Sequence[Record],
    config: ScenarioConfig | None = None,
) -> list[str]:
    """Validate wire-level noise records, duplicate IDs and corrupt values."""

    errors: list[str] = []
    by_event_id: dict[str, list[Record]] = defaultdict(list)
    for record in records:
        by_event_id[record.event.event_id].append(record)
        if record.noise_kind not in {"normal", "malformed", "schema_changed"}:
            errors.append(f"unknown noise kind {record.noise_kind!r}")
        value = record.wire_value
        if record.noise_kind == "malformed":
            try:
                json.loads(value)
            except (ValueError, UnicodeDecodeError):
                pass
            else:
                errors.append(
                    f"malformed record {record.event.event_id} parsed as valid JSON"
                )
            continue
        if record.noise_kind == "schema_changed":
            try:
                data = json.loads(value)
            except (ValueError, UnicodeDecodeError):
                errors.append(
                    f"schema-changed record {record.event.event_id} is not valid JSON"
                )
            else:
                if not isinstance(data, dict):
                    errors.append(
                        f"schema-changed record {record.event.event_id} is not an object"
                    )
                elif (
                    config is not None
                    and data.get("schema_version") == config.schema_version
                ):
                    errors.append(
                        f"schema-changed record {record.event.event_id} kept schema_version"
                    )
            continue
        try:
            parsed = parse_event(record.topic, value)
        except Exception as exc:  # noqa: BLE001 - report validation failures as strings
            errors.append(
                f"record {record.event.event_id} failed parsing: {exc}"
            )
        else:
            if parsed != record.event:
                errors.append(
                    f"record {record.event.event_id} wire value disagrees with envelope"
                )

    for event_id, group in by_event_id.items():
        if len(group) == 1:
            if group[0].duplicate:
                errors.append(f"duplicate record {event_id} has no original")
            continue
        originals = [record for record in group if not record.duplicate]
        if len(originals) != 1:
            errors.append(
                f"event {event_id} has {len(originals)} non-duplicate records"
            )
            continue
        original = originals[0]
        for duplicate in group:
            if duplicate is original:
                continue
            if not duplicate.duplicate:
                errors.append(f"event {event_id} duplicate is not marked")
            if duplicate.topic != original.topic or duplicate.key != original.key:
                errors.append(f"duplicate event {event_id} changed topic or key")
            if duplicate.wire_value != original.wire_value:
                errors.append(f"duplicate event {event_id} changed wire value")
            if duplicate.event != original.event:
                errors.append(f"duplicate event {event_id} changed envelope")
    return errors
