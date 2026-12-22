"""Session-domain behaviour: daily plans, login, heartbeats and logout."""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from functools import partial
from zoneinfo import ZoneInfo

import numpy as np

from .config import ActivityTierConfig, RegionConfig, ScenarioConfig, SessionConfig
from .contracts import (
    SessionHeartbeatPayload,
    SessionLoginPayload,
    SessionLogoutPayload,
    stable_uuid,
)
from .entities import Device, Player, PlayerTruth
from .purchases import schedule_session_purchases
from .randomness import probabilities, rng_for, unit_for
from .world import ActiveSession, World


@dataclass(frozen=True, slots=True)
class PlannedSession:
    session_id: str
    player_id: str
    device_id: str
    platform: str
    client_version: str
    ip_region: str
    start: datetime
    end: datetime


def _tier_lookup(config: ScenarioConfig) -> dict[str, ActivityTierConfig]:
    return {tier.name: tier for tier in config.activity_tiers}


def _choose_device(world: World, player_id: str, rng: np.random.Generator) -> Device:
    devices = world.dims.devices_by_player[player_id]
    if len(devices) == 1:
        return devices[0]
    # Players mostly play on their primary device.
    return devices[0] if rng.random() < 0.85 else devices[1]


def _sample_duration(rng: np.random.Generator, config: SessionConfig) -> timedelta:
    minutes = float(
        rng.lognormal(mean=math.log(config.median_minutes), sigma=config.sigma)
    )
    minutes = float(np.clip(minutes, config.min_minutes, config.max_minutes))
    return timedelta(minutes=minutes)


def _sample_session_count(rng: np.random.Generator, probs: list[float]) -> int:
    return 1 + int(rng.choice(len(probs), p=probabilities(probs)))


def _local_midnight_utc(local_date: date, zone: ZoneInfo) -> datetime:
    return datetime.combine(local_date, time.min, tzinfo=zone).astimezone(UTC)


def _heartbeat_at(
    world: World,
    session_id: str,
    base_time: datetime,
    sequence: int,
    config: SessionConfig,
) -> datetime:
    jitter = unit_for(world.config.seed, "heartbeat_interval", session_id, sequence)
    offset = (jitter * 2.0 - 1.0) * config.heartbeat_jitter_seconds
    return base_time + timedelta(seconds=config.heartbeat_interval_seconds + offset)


def _schedule_heartbeat(
    world: World,
    session: ActiveSession,
    base_time: datetime,
    sequence: int,
) -> None:
    at = _heartbeat_at(world, session.session_id, base_time, sequence, world.config.session)
    extends_session = (
        session.logout_pending or session.status == "in_match"
    )
    if (at < session.planned_end or extends_session) and at < world.run_end:
        world.schedule(at, partial(_heartbeat, world, session.session_id, sequence))


def _start_session(world: World, plan: PlannedSession) -> None:
    session = ActiveSession(
        session_id=plan.session_id,
        player_id=plan.player_id,
        device_id=plan.device_id,
        platform=plan.platform,
        client_version=plan.client_version,
        ip_region=plan.ip_region,
        start_time=plan.start,
        planned_end=plan.end,
    )
    world.active_sessions[plan.session_id] = session

    world.emit_session_event(
        event_type="login",
        natural_key=f"{plan.session_id}:login",
        event_time=plan.start,
        payload=SessionLoginPayload(
            player_id=session.player_id,
            session_id=session.session_id,
            device_id=session.device_id,
            platform=session.platform,
            client_version=session.client_version,
            ip_region=session.ip_region,
        ),
    )
    _schedule_heartbeat(world, session, plan.start, 1)
    schedule_session_purchases(world, session, plan.start, plan.end)
    world.schedule(plan.end, partial(_request_logout, world, plan.session_id))
    if world.config.matchmaking.enabled:
        from .matchmaking import schedule_queue_consideration

        schedule_queue_consideration(world, session, plan.start)


def _heartbeat(world: World, session_id: str, sequence: int) -> None:
    session = world.active_sessions.get(session_id)
    if session is None:
        return
    event_time = world.now
    extends_session = session.logout_pending or session.status == "in_match"
    if event_time >= session.planned_end and not extends_session:
        return

    session.heartbeat_seq = sequence
    world.emit_session_event(
        event_type="heartbeat",
        natural_key=f"{session_id}:heartbeat:{sequence}",
        event_time=event_time,
        payload=SessionHeartbeatPayload(
            player_id=session.player_id,
            session_id=session.session_id,
            device_id=session.device_id,
            platform=session.platform,
            client_version=session.client_version,
            ip_region=session.ip_region,
            heartbeat_seq=sequence,
        ),
    )
    _schedule_heartbeat(world, session, event_time, sequence + 1)


def _request_logout(world: World, session_id: str) -> None:
    session = world.active_sessions.get(session_id)
    if session is None:
        return
    if session.status == "in_match":
        # The player finishes the current match before logging out.
        session.logout_pending = True
        return
    if session.status == "queued":
        from .matchmaking import cancel_queue

        cancel_queue(world, session)
    finalize_logout(world, session)


def finalize_logout(world: World, session: ActiveSession) -> None:
    current = world.active_sessions.get(session.session_id)
    if current is not session:
        return
    world.active_sessions.pop(session.session_id, None)
    event_time = world.now
    duration_ms = int(round((event_time - session.start_time).total_seconds() * 1000))
    world.emit_session_event(
        event_type="logout",
        natural_key=f"{session.session_id}:logout",
        event_time=event_time,
        payload=SessionLogoutPayload(
            player_id=session.player_id,
            session_id=session.session_id,
            device_id=session.device_id,
            platform=session.platform,
            client_version=session.client_version,
            ip_region=session.ip_region,
            reason="normal",
            session_duration_ms=max(0, duration_ms),
        ),
    )


def _plan_player_day(
    world: World,
    player: Player,
    truth: PlayerTruth,
    region: RegionConfig,
    zone: ZoneInfo,
    local_date: date,
    *,
    is_weekend: bool,
    hour_probs: np.ndarray,
    tiers: dict[str, ActivityTierConfig],
) -> None:
    config = world.config
    created_local_date = player.account_created_at.astimezone(zone).date()
    if local_date < created_local_date:
        return
    age_days = (local_date - created_local_date).days
    if age_days >= truth.lifetime_days:
        return

    plan_rng = rng_for(config.seed, "daily_plan", player.player_id, local_date.isoformat())
    tier = tiers[truth.activity_tier]
    # Accounts created during the remaining capture are new signups and must get
    # their first session. Existing accounts that merely share the same local
    # signup date follow the normal daily activity probability.
    is_new_signup = age_days == 0 and player.account_created_at >= world.now
    if is_new_signup:
        active = True
    else:
        daily_probability = tier.daily_play_probability
        if is_weekend:
            daily_probability = min(1.0, daily_probability * config.weekend_activity_multiplier)
        active = bool(plan_rng.random() < daily_probability)
    if not active:
        return

    total_sessions = _sample_session_count(plan_rng, tier.session_count_probs)
    candidates: list[tuple[datetime, bool]] = []

    if is_new_signup:
        # A new account's first session happens shortly after signup.
        signup_start = player.account_created_at + timedelta(seconds=float(plan_rng.uniform(5.0, 90.0)))
        candidates.append((signup_start, True))
        remaining = total_sessions - 1
    else:
        remaining = total_sessions

    for _ in range(remaining):
        hour = int(plan_rng.choice(24, p=hour_probs))
        local_start = datetime(
            local_date.year,
            local_date.month,
            local_date.day,
            hour,
            int(plan_rng.integers(0, 60)),
            int(plan_rng.integers(0, 60)),
            tzinfo=zone,
        )
        candidates.append((local_start.astimezone(UTC), False))

    candidates.sort(key=lambda item: item[0])

    day_start = _local_midnight_utc(local_date, zone)
    day_end = _local_midnight_utc(local_date + timedelta(days=1), zone)
    earliest = max(day_start, world.now)
    if age_days == 0:
        earliest = max(earliest, player.account_created_at)


    busy_until = world.busy_until.get(player.player_id)
    accepted = 0
    for start, is_signup in candidates:
        if start < earliest:
            continue
        if not is_signup and start >= day_end:
            continue
        if busy_until is not None and start < busy_until:
            continue

        session_id = stable_uuid(
            "session", config.seed, player.player_id, local_date.isoformat(), accepted
        )
        session_rng = rng_for(config.seed, "session_plan", session_id)
        end = start + _sample_duration(session_rng, config.session)
        device = _choose_device(world, player.player_id, session_rng)
        rest_seconds = float(
            session_rng.uniform(
                config.session.rest_min_seconds, config.session.rest_max_seconds
            )
        )
        busy_until = end + timedelta(seconds=rest_seconds)
        world.busy_until[player.player_id] = busy_until

        plan = PlannedSession(
            session_id=session_id,
            player_id=player.player_id,
            device_id=device.device_id,
            platform=device.platform,
            client_version=device.client_version,
            ip_region=region.name,
            start=start,
            end=end,
        )
        world.schedule(start, partial(_start_session, world, plan))
        accepted += 1


def plan_region_day(world: World, region_name: str, local_date: date) -> None:
    """Create one local day's session plans for every eligible player in a region."""

    config = world.config
    region = config.region(region_name)
    zone = ZoneInfo(region.timezone)
    hour_probs = probabilities(config.hour_weights)
    tiers = _tier_lookup(config)
    is_weekend = local_date.weekday() >= 5

    for player in world.dims.players_by_region[region_name]:
        truth = world.dims.hidden_truth[player.player_id]
        _plan_player_day(
            world,
            player,
            truth,
            region,
            zone,
            local_date,
            is_weekend=is_weekend,
            hour_probs=hour_probs,
            tiers=tiers,
        )


def _plan_and_reschedule(world: World, region_name: str) -> None:
    config = world.config
    zone = ZoneInfo(config.region(region_name).timezone)
    local_date = world.now.astimezone(zone).date()
    plan_region_day(world, region_name, local_date)

    next_date = local_date + timedelta(days=1)
    next_midnight = _local_midnight_utc(next_date, zone)
    while next_midnight <= world.now:
        next_date += timedelta(days=1)
        next_midnight = _local_midnight_utc(next_date, zone)
    world.schedule(next_midnight, partial(_plan_and_reschedule, world, region_name))


def begin_region_schedule(world: World, region_name: str) -> None:
    """Plan the current local day immediately and schedule future local midnights."""

    _plan_and_reschedule(world, region_name)
