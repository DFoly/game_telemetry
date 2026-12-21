"""Session behaviour and realism checks."""

from __future__ import annotations

from collections import defaultdict
from datetime import UTC, datetime

from generators.config import load_config
from generators.contracts import SESSION_TOPIC, SessionEvent
from generators.runner import run_simulation
from generators.sinks import MemorySink
from generators.tests.helpers import tiny_config
from generators.validation import (
    ccu_by_local_hour,
    retention_rates,
    validate_session_events,
)


def _peak_hour_weights(start_hour: int = 18, end_hour: int = 22) -> list[float]:
    weights = [0.0] * 24
    for hour, weight in {start_hour: 0.2, start_hour + 1: 0.35, start_hour + 2: 0.35, start_hour + 3: 0.2, start_hour + 4: 0.1}.items():
        weights[hour % 24] = weight
    return weights


def test_sessions_follow_lifecycle_and_heartbeat_cadence() -> None:
    config = tiny_config()
    config = config.with_overrides(
        start_time=datetime(2026, 1, 5, 0, 0, tzinfo=UTC),
        duration_hours=30.0,
        hour_weights=_peak_hour_weights(),
        population=config.population.model_copy(update={"existing_players": 100, "history_days": 1}),
        session=config.session.model_copy(
            update={
                "min_minutes": 3,
                "median_minutes": 15,
                "sigma": 0.2,
                "max_minutes": 30,
                "heartbeat_interval_seconds": 120,
                "heartbeat_jitter_seconds": 2,
            }
        ),
    )
    sink = MemorySink()
    world = run_simulation(config, sink, speed=0.0)
    events: list[SessionEvent] = [record.event for record in sink.records]

    assert len({event.payload.session_id for event in events}) == 100
    assert validate_session_events(events, require_complete=True) == []
    assert all(record.topic == SESSION_TOPIC for record in sink.records)
    assert all(record.key == record.event.payload.player_id for record in sink.records)

    by_session: dict[str, list[SessionEvent]] = defaultdict(list)
    for event in events:
        by_session[event.payload.session_id].append(event)

    for session_events in by_session.values():
        ordered = sorted(session_events, key=lambda e: e.event_time)
        assert [e.event_type for e in ordered][0] == "login"
        assert [e.event_type for e in ordered][-1] == "logout"
        login, logout = ordered[0], ordered[-1]
        heartbeats = ordered[1:-1]
        assert [e.payload.heartbeat_seq for e in heartbeats] == list(range(1, len(heartbeats) + 1))

        common = {
            "player_id",
            "session_id",
            "device_id",
            "platform",
            "client_version",
            "ip_region",
        }
        login_identity = {name: getattr(login.payload, name) for name in common}
        for event in ordered[1:]:
            assert {name: getattr(event.payload, name) for name in common} == login_identity

        device_ids = {device.device_id for device in world.dims.devices_by_player[login.payload.player_id]}
        assert login.payload.device_id in device_ids

        previous_time = login.event_time
        for heartbeat in heartbeats:
            interval = (heartbeat.event_time - previous_time).total_seconds()
            assert 118.0 - 1e-6 <= interval <= 122.0 + 1e-6
            previous_time = heartbeat.event_time
        assert logout.event_time >= previous_time
        expected_ms = round((logout.event_time - login.event_time).total_seconds() * 1000)
        assert abs(logout.payload.session_duration_ms - expected_ms) <= 1


def test_ccu_curve_peaks_in_local_evening_not_utc() -> None:
    config = tiny_config()
    config = config.with_overrides(
        start_time=datetime(2026, 1, 5, 0, 0, tzinfo=UTC),
        duration_hours=48.0,
        hour_weights=_peak_hour_weights(),
        regions=[config.regions[0].model_copy(update={"timezone": "America/New_York"})],
        population=config.population.model_copy(update={"existing_players": 400, "history_days": 2}),
        session=config.session.model_copy(
            update={
                "median_minutes": 45,
                "sigma": 0.2,
                "max_minutes": 60,
                "heartbeat_interval_seconds": 300,
                "heartbeat_jitter_seconds": 5,
            }
        ),
    )
    sink = MemorySink()
    world = run_simulation(config, sink, speed=0.0)
    events: list[SessionEvent] = [record.event for record in sink.records]
    assert validate_session_events(events) == []

    local_curve = ccu_by_local_hour(
        events, world.dims, timezone="America/New_York", region="test-region", step_minutes=10
    )
    utc_curve = ccu_by_local_hour(
        events, world.dims, timezone="UTC", region="test-region", step_minutes=10
    )

    local_peak = max(local_curve, key=local_curve.get)
    utc_peak = max(utc_curve, key=utc_curve.get)
    assert 18 <= local_peak <= 22
    assert sum(local_curve[h] for h in range(18, 23)) > sum(local_curve[h] for h in range(0, 7))
    assert utc_peak not in range(18, 23)  # evening in New York is late night/early morning UTC


def test_new_player_retention_decays() -> None:
    base = load_config()
    config = tiny_config()
    config = config.with_overrides(
        start_time=datetime(2026, 1, 5, 0, 0, tzinfo=UTC),
        duration_hours=33 * 24.0,
        population=config.population.model_copy(
            update={"existing_players": 0, "history_days": 1, "signups_per_day": 40}
        ),
        activity_tiers=base.activity_tiers,
        lifetime_segments=base.lifetime_segments,
        session=config.session.model_copy(
            update={
                "median_minutes": 5,
                "sigma": 0.2,
                "max_minutes": 10,
                "heartbeat_interval_seconds": 3600,
                "heartbeat_jitter_seconds": 1,
            }
        ),
    )
    sink = MemorySink()
    world = run_simulation(config, sink, speed=0.0)
    events: list[SessionEvent] = [record.event for record in sink.records]
    assert validate_session_events(events) == []

    rates = retention_rates(events, world.dims, config, days=(1, 7, 30))
    assert set(rates) == {1, 7, 30}
    assert all(stat.eligible_players > 0 for stat in rates.values())
    assert rates[1].rate > rates[7].rate > rates[30].rate > 0
    assert rates[30].retained_players > 0
