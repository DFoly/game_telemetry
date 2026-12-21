"""Server capacity, selection, incidents and periodic server metric snapshots."""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from functools import partial

from .config import IncidentConfig, ScenarioConfig
from .contracts import ServerMetricsPayload
from .entities import Server
from .randomness import unit_for
from .world import World


@dataclass(slots=True)
class ServerRuntime:
    server: Server
    reserved: dict[str, int] = field(default_factory=dict)
    active: dict[str, int] = field(default_factory=dict)

    @property
    def reserved_players(self) -> int:
        return sum(self.reserved.values())

    @property
    def active_players(self) -> int:
        return sum(self.active.values())

    @property
    def occupancy(self) -> int:
        return self.reserved_players + self.active_players

    @property
    def active_matches(self) -> int:
        return len(self.active)

    def reserve(self, match_id: str, players: int) -> None:
        self.reserved[match_id] = players

    def activate(self, match_id: str) -> None:
        players = self.reserved.pop(match_id)
        self.active[match_id] = players

    def release(self, match_id: str) -> None:
        self.active.pop(match_id, None)
        self.reserved.pop(match_id, None)


@dataclass(frozen=True, slots=True)
class ServerModifiers:
    degraded: bool
    latency_add_ms: float
    packet_loss_add_pct: float
    tick_rate_factor: float
    capacity_factor: float


def init_servers(world: World) -> None:
    world.server_state = {
        server.server_id: ServerRuntime(server) for server in world.dims.servers
    }


def _incident_window(
    config: ScenarioConfig, incident: IncidentConfig
) -> tuple[datetime, datetime]:
    start = config.start_time + timedelta(minutes=incident.start_after_minutes)
    return start, start + timedelta(minutes=incident.duration_minutes)


def server_modifiers(world: World, server_id: str, at: datetime) -> ServerModifiers:
    latency = 0.0
    loss = 0.0
    tick_factor = 1.0
    capacity_factor = 1.0
    degraded = False
    for incident in world.config.incidents:
        if incident.server_id != server_id:
            continue
        start, end = _incident_window(world.config, incident)
        if start <= at < end:
            degraded = True
            latency += incident.latency_add_ms
            loss += incident.packet_loss_add_pct
            tick_factor *= incident.tick_rate_factor
            capacity_factor *= incident.capacity_factor
    return ServerModifiers(
        degraded=degraded,
        latency_add_ms=latency,
        packet_loss_add_pct=min(100.0, loss),
        tick_rate_factor=tick_factor,
        capacity_factor=capacity_factor,
    )


def effective_capacity(server: Server, modifiers: ServerModifiers) -> int:
    return max(0, math.floor(server.capacity * modifiers.capacity_factor + 1e-9))


def select_server(world: World, region: str, players_needed: int) -> ServerRuntime | None:
    """Choose a non-degraded, least-loaded server with room, then by server_id."""

    candidates: list[tuple[tuple[int, float, str], ServerRuntime]] = []
    for state in world.server_state.values():
        if state.server.region != region:
            continue
        modifiers = server_modifiers(world, state.server.server_id, world.now)
        capacity = effective_capacity(state.server, modifiers)
        if capacity - state.occupancy < players_needed:
            continue
        load = state.occupancy / capacity if capacity > 0 else 1.0
        rank = (1 if modifiers.degraded else 0, load, state.server.server_id)
        candidates.append((rank, state))
    if not candidates:
        return None
    candidates.sort(key=lambda item: item[0])
    return candidates[0][1]


def _noise(world: World, server_id: str, at: datetime, label: str, amplitude: float) -> float:
    draw = unit_for(world.config.seed, "server_metric", server_id, at.isoformat(), label)
    return (draw * 2.0 - 1.0) * amplitude


def sample_server_metrics(
    world: World, state: ServerRuntime, at: datetime
) -> ServerMetricsPayload:
    server = state.server
    config = world.config.server_metrics
    modifiers = server_modifiers(world, server.server_id, at)
    capacity = effective_capacity(server, modifiers)
    utilization = state.active_players / max(1, capacity)

    cpu = config.cpu_base_pct + utilization * config.cpu_load_span_pct
    cpu += _noise(world, server.server_id, at, "cpu", config.cpu_noise_pct)

    tick_rate = (
        config.tick_rate_base_hz
        - min(utilization, 1.0) * config.tick_rate_load_drop_hz
    ) * modifiers.tick_rate_factor
    tick_rate += _noise(
        world, server.server_id, at, "tick_rate", config.tick_rate_noise_hz
    )

    ping = (
        config.ping_base_ms
        + (utilization**1.5) * config.ping_load_span_ms
        + modifiers.latency_add_ms
    )
    ping += _noise(world, server.server_id, at, "ping", config.ping_noise_ms)

    load = min(utilization, 1.0)
    loss = (
        config.packet_loss_base_pct
        + load**2 * config.packet_loss_load_span_pct
        + modifiers.packet_loss_add_pct
    )
    loss += _noise(
        world, server.server_id, at, "packet_loss", config.packet_loss_noise_pct
    )

    return ServerMetricsPayload(
        server_id=server.server_id,
        region=server.region,
        player_count=state.active_players,
        capacity=server.capacity,
        active_matches=state.active_matches,
        cpu_pct=round(min(100.0, max(0.0, cpu)), 2),
        tick_rate_hz=round(max(1.0, tick_rate), 2),
        ping_ms=round(max(0.0, ping), 2),
        packet_loss_pct=round(min(100.0, max(0.0, loss)), 2),
        degraded=modifiers.degraded,
    )


def _emit_metrics_tick(world: World) -> None:
    event_time = world.now
    for state in world.server_state.values():
        payload = sample_server_metrics(world, state, event_time)
        world.emit_server_metrics_event(
            natural_key=f"{payload.server_id}:{event_time.isoformat()}",
            event_time=event_time,
            payload=payload,
        )

    next_time = event_time + timedelta(seconds=world.config.server_metrics.interval_seconds)
    if next_time < world.run_end:
        world.schedule(next_time, partial(_emit_metrics_tick, world))


def begin_server_metrics(world: World) -> None:
    """Schedule periodic server snapshots from the publishing window onward."""

    if not world.config.server_metrics.enabled:
        return
    if world.publish_start >= world.run_end:
        return
    world.schedule(world.publish_start, partial(_emit_metrics_tick, world))
