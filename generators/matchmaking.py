"""Region/mode matchmaking queues and per-player match lifecycle."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from functools import partial
from typing import TYPE_CHECKING

from .config import ModeConfig
from .contracts import (
    MatchEndedPayload,
    MatchFoundPayload,
    MatchStartedPayload,
    QueueJoinedPayload,
    stable_uuid,
)
from .gameplay import build_match_gameplay_plan
from .randomness import probabilities, rng_for
from .reports import schedule_match_reports
from .servers import ServerRuntime, select_server
from .world import World

if TYPE_CHECKING:
    from .world import ActiveSession


@dataclass(slots=True)
class QueueEntry:
    ticket_id: str
    session_id: str
    player_id: str
    region: str
    game_id: str
    mode: str
    ranked: bool
    joined_at: datetime
    skill: float


@dataclass(slots=True)
class MatchPlayer:
    player_id: str
    session_id: str
    ticket_id: str
    joined_at: datetime
    team_id: str


@dataclass(slots=True)
class MatchRuntime:
    match_id: str
    region: str
    game_id: str
    mode: str
    ranked: bool
    server_id: str
    max_team_size: int
    players: list[MatchPlayer]
    found_at: datetime
    start_at: datetime
    duration_seconds: float
    winner_team_id: str
    started_at: datetime | None = None
    ended_at: datetime | None = None


def _mode_config(world: World, mode_name: str) -> ModeConfig:
    for mode in world.config.modes:
        if mode.mode == mode_name:
            return mode
    raise KeyError(mode_name)


def _required_players(world: World, mode_name: str) -> int:
    return 2 * _mode_config(world, mode_name).max_team_size


def schedule_queue_consideration(
    world: World, session: ActiveSession, base_time: datetime
) -> None:
    """Schedule the next idle-to-queue decision for a session."""

    config = world.config.matchmaking
    if not config.enabled:
        return
    if session.logout_pending or session.status != "idle":
        return
    attempt = session.queue_attempts
    delay_rng = rng_for(world.config.seed, "queue_delay", session.session_id, attempt)
    if attempt == 0:
        delay = float(
            delay_rng.uniform(
                config.queue_delay_min_seconds, config.queue_delay_max_seconds
            )
        )
    else:
        delay = float(
            delay_rng.uniform(
                config.post_match_delay_min_seconds,
                config.post_match_delay_max_seconds,
            )
        )
    at = base_time + timedelta(seconds=delay)
    if at >= session.planned_end or at >= world.run_end:
        return
    world.schedule(at, partial(_consider_queue, world, session.session_id, attempt))


def _consider_queue(world: World, session_id: str, attempt: int) -> None:
    session = world.active_sessions.get(session_id)
    if session is None or session.logout_pending or session.status != "idle":
        return
    if world.now >= session.planned_end:
        return
    if session.queue_attempts != attempt:
        return
    session.queue_attempts += 1

    config = world.config.matchmaking
    choice_rng = rng_for(world.config.seed, "queue_choice", session.session_id, attempt)
    if float(choice_rng.random()) >= config.queue_probability:
        return

    modes = world.config.modes
    mode_index = int(
        choice_rng.choice(len(modes), p=probabilities([mode.weight for mode in modes]))
    )
    mode = modes[mode_index]
    ticket_id = stable_uuid("queue_ticket", world.config.seed, session.session_id, attempt)
    entry = QueueEntry(
        ticket_id=ticket_id,
        session_id=session.session_id,
        player_id=session.player_id,
        region=session.ip_region,
        game_id=mode.game_id,
        mode=mode.mode,
        ranked=mode.ranked,
        joined_at=world.now,
        skill=world.dims.hidden_truth[session.player_id].true_skill,
    )
    key = (entry.region, entry.mode)
    bucket = world.queues.setdefault(key, {})
    bucket[ticket_id] = entry
    world.queue_tickets[ticket_id] = entry

    session.status = "queued"
    session.queue_ticket_id = ticket_id
    world.emit_match_event(
        event_type="queue_joined",
        natural_key=f"{ticket_id}:{entry.player_id}:queue_joined",
        event_time=world.now,
        payload=QueueJoinedPayload(
            player_id=entry.player_id,
            session_id=entry.session_id,
            queue_ticket_id=ticket_id,
            game_id=entry.game_id,
            mode=entry.mode,
            region=entry.region,
            ranked=entry.ranked,
        ),
    )
    world.schedule(
        world.now + timedelta(seconds=config.max_queue_seconds),
        partial(_queue_timeout, world, ticket_id),
    )
    _ensure_ticking(world, key, world.now)


def _ensure_ticking(world: World, key: tuple[str, str], now_time: datetime) -> None:
    if key in world.queue_ticking:
        return
    bucket = world.queues.get(key)
    if not bucket:
        return
    if len(bucket) < _required_players(world, key[1]):
        return
    world.queue_ticking.add(key)
    tick = timedelta(seconds=world.config.matchmaking.tick_seconds)
    world.schedule(now_time + tick, partial(_matchmaker_tick, world, key[0], key[1]))


def _queue_timeout(world: World, ticket_id: str) -> None:
    entry = world.queue_tickets.pop(ticket_id, None)
    if entry is None:
        return
    key = (entry.region, entry.mode)
    bucket = world.queues.get(key)
    if bucket is not None:
        bucket.pop(ticket_id, None)
        if not bucket:
            world.queues.pop(key, None)
    session = world.active_sessions.get(entry.session_id)
    if (
        session is not None
        and session.queue_ticket_id == ticket_id
        and session.status == "queued"
    ):
        session.status = "idle"
        session.queue_ticket_id = None


def cancel_queue(world: World, session: ActiveSession) -> None:
    """Remove a queued session's ticket when it logs out before a match."""

    ticket_id = session.queue_ticket_id
    if ticket_id is None:
        return
    entry = world.queue_tickets.pop(ticket_id, None)
    if entry is not None:
        key = (entry.region, entry.mode)
        bucket = world.queues.get(key)
        if bucket is not None:
            bucket.pop(ticket_id, None)
            if not bucket:
                world.queues.pop(key, None)
    session.queue_ticket_id = None
    if session.status == "queued":
        session.status = "idle"


def _matchmaker_tick(world: World, region: str, mode_name: str) -> None:
    key = (region, mode_name)
    world.queue_ticking.discard(key)
    bucket = world.queues.get(key)
    if not bucket:
        world.queues.pop(key, None)
        return

    required = _required_players(world, mode_name)
    if len(bucket) < required:
        return

    config = world.config.matchmaking
    mode = _mode_config(world, mode_name)

    while len(bucket) >= required:
        anchor = min(bucket.values(), key=lambda entry: (entry.joined_at, entry.ticket_id))
        waited = max(0.0, (world.now - anchor.joined_at).total_seconds())
        window = min(
            config.skill_window_max,
            config.skill_window_initial + config.skill_window_expansion_per_second * waited,
        )
        candidates = [
            entry
            for entry in bucket.values()
            if abs(entry.skill - anchor.skill) <= window
        ]
        if len(candidates) < required:
            break
        candidates.sort(
            key=lambda entry: (
                abs(entry.skill - anchor.skill),
                entry.joined_at,
                entry.ticket_id,
            )
        )
        selected = candidates[:required]
        if anchor not in selected:
            selected = [anchor, *candidates[: required - 1]]

        server = select_server(world, region, required)
        if server is None:
            break
        _form_match(world, mode, selected, server)
        bucket = world.queues.get(key, {})

    if not bucket:
        world.queues.pop(key, None)
        return
    if len(bucket) >= required:
        _ensure_ticking(world, key, world.now)


def _form_match(
    world: World,
    mode: ModeConfig,
    selected: list[QueueEntry],
    server_state: ServerRuntime,
) -> None:
    config = world.config.matchmaking
    seed = world.config.seed
    found_at = world.now
    region = selected[0].region
    ticket_ids = "|".join(sorted(entry.ticket_id for entry in selected))
    match_id = stable_uuid(
        "match",
        seed,
        region,
        mode.mode,
        found_at.isoformat(),
        ticket_ids,
    )
    team_ids = [
        stable_uuid("team", seed, match_id, team_index + 1) for team_index in range(2)
    ]

    # Alternate skill-sorted players across the two teams to keep them balanced.
    ordered = sorted(
        selected,
        key=lambda entry: (-entry.skill, entry.joined_at, entry.ticket_id),
    )
    players: list[MatchPlayer] = []
    for index, entry in enumerate(ordered):
        players.append(
            MatchPlayer(
                player_id=entry.player_id,
                session_id=entry.session_id,
                ticket_id=entry.ticket_id,
                joined_at=entry.joined_at,
                team_id=team_ids[index % 2],
            )
        )

    key = (region, mode.mode)
    bucket = world.queues.get(key)
    for entry in selected:
        world.queue_tickets.pop(entry.ticket_id, None)
        if bucket is not None:
            bucket.pop(entry.ticket_id, None)

    server_state.reserve(match_id, len(players))
    duration_seconds = float(
        rng_for(seed, "match_duration", match_id).uniform(
            config.match_duration_min_seconds, config.match_duration_max_seconds
        )
    )
    winner_team_id = (
        team_ids[0] if rng_for(seed, "match_winner", match_id).random() < 0.5 else team_ids[1]
    )
    match = MatchRuntime(
        match_id=match_id,
        region=region,
        game_id=mode.game_id,
        mode=mode.mode,
        ranked=mode.ranked,
        server_id=server_state.server.server_id,
        max_team_size=mode.max_team_size,
        players=players,
        found_at=found_at,
        start_at=found_at + timedelta(seconds=config.match_start_delay_seconds),
        duration_seconds=duration_seconds,
        winner_team_id=winner_team_id,
    )
    world.matches[match_id] = match

    for player in players:
        session = world.active_sessions.get(player.session_id)
        if session is not None:
            session.status = "in_match"
            session.queue_ticket_id = None
            session.current_match_id = match_id
        queue_time_ms = int(round((found_at - player.joined_at).total_seconds() * 1000))
        world.emit_match_event(
            event_type="match_found",
            natural_key=f"{match_id}:{player.player_id}:match_found",
            event_time=found_at,
            payload=MatchFoundPayload(
                player_id=player.player_id,
                session_id=player.session_id,
                queue_ticket_id=player.ticket_id,
                match_id=match_id,
                queue_time_ms=max(0, queue_time_ms),
                game_id=mode.game_id,
                mode=mode.mode,
                region=region,
                ranked=mode.ranked,
                server_id=match.server_id,
            ),
        )

    world.schedule(match.start_at, partial(_start_match, world, match_id))


def _start_match(world: World, match_id: str) -> None:
    match = world.matches.get(match_id)
    if match is None or match.started_at is not None:
        return
    started_at = world.now
    match.started_at = started_at
    state = world.server_state.get(match.server_id)
    if state is not None:
        state.activate(match_id)

    for player in match.players:
        world.emit_match_event(
            event_type="match_started",
            natural_key=f"{match_id}:{player.player_id}:match_started",
            event_time=started_at,
            payload=MatchStartedPayload(
                player_id=player.player_id,
                session_id=player.session_id,
                match_id=match_id,
                team_id=player.team_id,
                game_id=match.game_id,
                mode=match.mode,
                region=match.region,
                ranked=match.ranked,
                server_id=match.server_id,
            ),
        )

    if world.config.gameplay.enabled:
        plan = build_match_gameplay_plan(world, match)
        match.winner_team_id = plan.winner_team_id
        for planned in plan.events:
            world.emit_gameplay_event(
                event_type=planned.event_type,
                natural_key=planned.natural_key,
                event_time=planned.event_time,
                payload=planned.payload,
            )

    end_at = started_at + timedelta(seconds=match.duration_seconds)
    world.schedule(end_at, partial(_end_match, world, match_id))


def _end_match(world: World, match_id: str) -> None:
    match = world.matches.pop(match_id, None)
    if match is None:
        return
    ended_at = world.now
    match.ended_at = ended_at
    state = world.server_state.get(match.server_id)
    if state is not None:
        state.release(match_id)

    started_at = match.started_at or match.found_at
    duration_ms = max(0, int(round((ended_at - started_at).total_seconds() * 1000)))
    for player in match.players:
        world.emit_match_event(
            event_type="match_ended",
            natural_key=f"{match_id}:{player.player_id}:match_ended",
            event_time=ended_at,
            payload=MatchEndedPayload(
                player_id=player.player_id,
                session_id=player.session_id,
                match_id=match_id,
                team_id=player.team_id,
                game_id=match.game_id,
                mode=match.mode,
                region=match.region,
                ranked=match.ranked,
                server_id=match.server_id,
                duration_ms=duration_ms,
                won=player.team_id == match.winner_team_id,
            ),
        )

    schedule_match_reports(world, match, ended_at)

    for player in match.players:
        session = world.active_sessions.get(player.session_id)
        if session is None or session.current_match_id != match_id:
            continue
        session.current_match_id = None
        session.status = "idle"
        if session.logout_pending:
            from .behavior import finalize_logout

            finalize_logout(world, session)
        else:
            schedule_queue_consideration(world, session, ended_at)
