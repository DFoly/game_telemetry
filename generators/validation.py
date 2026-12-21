"""Validation helpers for emitted session events and realism checks."""

from __future__ import annotations

from bisect import bisect_right
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
import math
from zoneinfo import ZoneInfo

from .config import ScenarioConfig
from .contracts import MatchEvent, ServerMetricsEvent, SessionEvent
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


def _mode_team_sizes(dims: Dimensions | None) -> dict[str, int]:
    if dims is None:
        return {}
    return {mode.mode: mode.max_team_size for mode in dims.modes}


def validate_match_events(
    events: Sequence[MatchEvent],
    dims: Dimensions | None = None,
    *,
    require_complete: bool = False,
) -> list[str]:
    """Return matchmaking invariant violations (empty when valid).

    Without ``require_complete``, a match or queue ticket can be partially
    visible when the publishing window clips events at its start or end.
    """

    errors: list[str] = []
    seen_ids: set[str] = set()
    queue_joined_by_ticket: dict[str, MatchEvent] = {}
    found_by_ticket: dict[str, list[MatchEvent]] = defaultdict(list)

    for event in events:
        if event.event_id in seen_ids:
            errors.append(f"duplicate event_id emitted: {event.event_id}")
        seen_ids.add(event.event_id)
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
) -> list[str]:
    """Return server metric invariant violations (empty when valid)."""

    errors: list[str] = []
    seen_ids: set[str] = set()
    last_time: dict[str, datetime] = {}
    servers = {server.server_id: server for server in dims.servers} if dims else {}

    for event in events:
        if event.event_id in seen_ids:
            errors.append(f"duplicate event_id emitted: {event.event_id}")
        seen_ids.add(event.event_id)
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
) -> list[str]:
    """Check metric snapshots against server occupancy rebuilt from match events.

    The match events must cover matches active during the checked window (for
    example, a run with no warm-up and a window ending before ingest clipping).
    """

    errors: list[str] = []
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
) -> list[str]:
    """Check reserved plus active match slots never exceed server capacity."""

    errors: list[str] = []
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
