"""Matchmaking, server assignment, incidents and server metrics checks."""

from __future__ import annotations

from collections import defaultdict
from datetime import UTC, datetime, timedelta

from generators.config import ScenarioConfig
from generators.contracts import (
    MATCH_TOPIC,
    SERVER_METRICS_TOPIC,
    SESSION_TOPIC,
    MatchEvent,
    ServerMetricsEvent,
    SessionEvent,
    parse_event,
    serialize_event,
)
from generators.runner import run_simulation
from generators.sinks import MemorySink
from generators.tests.helpers import modify_section, tiny_config
from generators.validation import (
    queue_time_summary,
    validate_match_events,
    validate_server_capacity,
    validate_server_metrics,
    validate_server_occupancy,
    validate_session_events,
)


def _single_hour_weights() -> list[float]:
    weights = [0.0] * 24
    weights[18] = 1.0
    return weights


def _two_hour_weights() -> list[float]:
    weights = [0.0] * 24
    weights[18] = 1.0
    weights[19] = 0.5
    return weights


def _match_ready_config(
    *,
    players: int = 240,
    modes: list[dict[str, object]] | None = None,
    regions: list[dict[str, object]] | None = None,
    duration_hours: float = 4.0,
    hour_weights: list[float] | None = None,
    session_minutes: tuple[float, float, float] = (30.0, 45.0, 60.0),
) -> ScenarioConfig:
    config = tiny_config()
    updates: dict[str, object] = {
        "start_time": datetime(2026, 1, 5, 18, 0, tzinfo=UTC),
        "duration_hours": duration_hours,
        "hour_weights": hour_weights or _two_hour_weights(),
    }
    if modes is not None:
        updates["modes"] = modes
    if regions is not None:
        updates["regions"] = regions
    config = config.with_overrides(**updates)
    min_minutes, median_minutes, max_minutes = session_minutes
    config = modify_section(config, "population", existing_players=players)
    config = modify_section(
        config,
        "session",
        min_minutes=min_minutes,
        median_minutes=median_minutes,
        sigma=0.15,
        max_minutes=max_minutes,
        heartbeat_interval_seconds=120,
        heartbeat_jitter_seconds=2,
    )
    config = modify_section(
        config,
        "matchmaking",
        enabled=True,
        queue_probability=1.0,
        queue_delay_min_seconds=0.0,
        queue_delay_max_seconds=2.0,
        post_match_delay_min_seconds=900.0,
        post_match_delay_max_seconds=1800.0,
        tick_seconds=1.0,
        skill_window_initial=0.5,
        skill_window_max=2.5,
        skill_window_expansion_per_second=0.05,
        max_queue_seconds=120.0,
        match_start_delay_seconds=1.0,
        match_duration_min_seconds=60.0,
        match_duration_max_seconds=180.0,
    )
    return config


def _events_by_topic(sink: MemorySink) -> dict[str, list[object]]:
    grouped: dict[str, list[object]] = defaultdict(list)
    for record in sink.records:
        grouped[record.topic].append(record.event)
    return grouped


def test_match_lifecycle_teams_servers_and_metrics() -> None:
    config = _match_ready_config()
    config = modify_section(config, "server_metrics", enabled=True, interval_seconds=30.0)
    sink = MemorySink()
    world = run_simulation(config, sink, speed=0.0)
    grouped = _events_by_topic(sink)
    sessions: list[SessionEvent] = grouped[SESSION_TOPIC]  # type: ignore[assignment]
    matches: list[MatchEvent] = grouped[MATCH_TOPIC]  # type: ignore[assignment]
    metrics: list[ServerMetricsEvent] = grouped[SERVER_METRICS_TOPIC]  # type: ignore[assignment]

    assert sessions and matches and metrics
    assert validate_session_events(sessions, require_complete=True) == []
    assert validate_match_events(matches, world.dims, require_complete=True) == []
    assert validate_server_metrics(metrics, world.dims) == []
    assert validate_server_capacity(matches, world.dims) == []
    assert (
        validate_server_occupancy(
            matches,
            metrics,
            start=config.start_time,
            end=config.end_time - timedelta(seconds=1),
        )
        == []
    )

    by_key: dict[str, str] = {}
    for record in sink.records:
        assert parse_event(record.topic, serialize_event(record.event)) == record.event
        if record.topic == MATCH_TOPIC:
            assert record.key == record.event.payload.player_id
            by_key[record.event.event_id] = record.key
        elif record.topic == SERVER_METRICS_TOPIC:
            assert record.key == record.event.payload.server_id
    assert by_key

    stages: dict[str, dict[str, list[MatchEvent]]] = defaultdict(
        lambda: {"match_found": [], "match_started": [], "match_ended": []}
    )
    for event in matches:
        if event.event_type in ("match_found", "match_started", "match_ended"):
            stages[event.payload.match_id][event.event_type].append(event)

    assert stages
    for match_id, match_stages in stages.items():
        assert len(match_stages["match_found"]) == 10
        assert len(match_stages["match_started"]) == 10
        assert len(match_stages["match_ended"]) == 10
        teams: dict[str, int] = defaultdict(int)
        for event in match_stages["match_started"]:
            teams[event.payload.team_id] += 1
        assert sorted(teams.values()) == [5, 5]
        assert len({event.payload.server_id for event in match_stages["match_found"]}) == 1

    summary = queue_time_summary(matches)
    assert summary.count > 0
    assert summary.p50_ms > 0
    assert summary.max_ms >= summary.p50_ms

    # Alternating skill-sorted teams keep average team strength gaps small.
    gaps: list[float] = []
    for match_stages in stages.values():
        started = match_stages["match_started"]
        if len(started) != 10:
            continue
        team_skill: dict[str, float] = defaultdict(float)
        for event in started:
            team_skill[event.payload.team_id] += world.dims.hidden_truth[
                event.payload.player_id
            ].true_skill
        assert len(team_skill) == 2
        gaps.append(abs(next(iter(team_skill.values())) - list(team_skill.values())[1]))
    assert gaps
    assert sum(gaps) / len(gaps) < 2.0
    assert max(gaps) < 4.0


def test_queued_sessions_cancel_or_time_out_on_logout() -> None:
    for max_queue_seconds in (10.0, 10_000.0):
        config = tiny_config()
        config = config.with_overrides(
            start_time=datetime(2026, 1, 5, 18, 0, tzinfo=UTC),
            duration_hours=2.0,
            hour_weights=_single_hour_weights(),
        )
        config = modify_section(config, "population", existing_players=20)
        config = modify_section(
            config,
            "session",
            min_minutes=2,
            median_minutes=5,
            sigma=0.15,
            max_minutes=8,
        )
        config = modify_section(
            config,
            "matchmaking",
            enabled=True,
            queue_probability=1.0,
            queue_delay_min_seconds=0.0,
            queue_delay_max_seconds=1.0,
            tick_seconds=10_000.0,
            max_queue_seconds=max_queue_seconds,
        )
        sink = MemorySink()
        world = run_simulation(config, sink, speed=0.0)
        grouped = _events_by_topic(sink)
        matches: list[MatchEvent] = grouped[MATCH_TOPIC]  # type: ignore[assignment]
        sessions: list[SessionEvent] = grouped[SESSION_TOPIC]  # type: ignore[assignment]

        queue_joined = [e for e in matches if e.event_type == "queue_joined"]
        assert len(queue_joined) == 20
        assert not [e for e in matches if e.event_type == "match_found"]
        assert validate_match_events(matches, world.dims) == []
        assert validate_session_events(sessions, require_complete=True) == []
        assert world.queues == {}
        assert world.queue_tickets == {}
        assert world.active_sessions == {}


def test_incident_metrics_and_healthy_server_preference() -> None:
    config = _match_ready_config(
        players=120,
        modes=[
            {
                "game_id": "arena",
                "mode": "casual_2v2",
                "max_team_size": 2,
                "ranked": False,
                "weight": 1.0,
            }
        ],
        regions=[
            {
                "name": "test-region",
                "timezone": "UTC",
                "weight": 1.0,
                "countries": ["DE"],
                "server_count": 2,
                "server_capacity": 200,
            }
        ],
    )
    config = modify_section(config, "server_metrics", enabled=True, interval_seconds=30.0)
    config = config.with_overrides(
        incidents=[
            {
                "server_id": "test-region-srv-001",
                "start_after_minutes": 10.0,
                "duration_minutes": 60.0,
                "latency_add_ms": 120.0,
                "packet_loss_add_pct": 8.0,
                "tick_rate_factor": 0.75,
                "capacity_factor": 0.6,
            }
        ]
    )
    sink = MemorySink()
    world = run_simulation(config, sink, speed=0.0)
    grouped = _events_by_topic(sink)
    matches: list[MatchEvent] = grouped[MATCH_TOPIC]  # type: ignore[assignment]
    metrics: list[ServerMetricsEvent] = grouped[SERVER_METRICS_TOPIC]  # type: ignore[assignment]

    assert validate_match_events(matches, world.dims) == []
    assert validate_server_metrics(metrics, world.dims) == []
    assert validate_server_capacity(matches, world.dims) == []
    assert (
        validate_server_occupancy(
            matches,
            metrics,
            start=config.start_time,
            end=config.end_time - timedelta(seconds=1),
        )
        == []
    )

    incident_start = config.start_time + timedelta(minutes=10)
    incident_end = incident_start + timedelta(minutes=60)
    found_during_incident = [
        e
        for e in matches
        if e.event_type == "match_found"
        and incident_start <= e.event_time < incident_end
    ]
    assert found_during_incident
    assert {e.payload.server_id for e in found_during_incident} == {
        "test-region-srv-002"
    }

    degraded_snapshots = [
        e
        for e in metrics
        if e.payload.server_id == "test-region-srv-001"
        and incident_start <= e.event_time < incident_end
    ]
    healthy_snapshots = [
        e
        for e in metrics
        if e.payload.server_id == "test-region-srv-002"
        and incident_start <= e.event_time < incident_end
    ]
    assert degraded_snapshots and healthy_snapshots
    assert all(e.payload.degraded for e in degraded_snapshots)
    assert all(not e.payload.degraded for e in healthy_snapshots)
    assert min(e.payload.ping_ms for e in degraded_snapshots) >= 120.0
    assert min(e.payload.packet_loss_pct for e in degraded_snapshots) >= 7.0
    assert max(e.payload.tick_rate_hz for e in degraded_snapshots) <= 46.0
    assert max(e.payload.ping_ms for e in healthy_snapshots) < 80.0
    assert max(e.payload.packet_loss_pct for e in healthy_snapshots) < 5.0
    assert min(e.payload.tick_rate_hz for e in healthy_snapshots) > 50.0

    before_incident = [
        e
        for e in metrics
        if e.payload.server_id == "test-region-srv-001" and e.event_time < incident_start
    ]
    assert before_incident
    assert all(not e.payload.degraded for e in before_incident)


def test_incident_capacity_factor_limits_new_matches() -> None:
    config = _match_ready_config(
        players=120,
        modes=[
            {
                "game_id": "arena",
                "mode": "casual_2v2",
                "max_team_size": 2,
                "ranked": False,
                "weight": 1.0,
            }
        ],
        regions=[
            {
                "name": "test-region",
                "timezone": "UTC",
                "weight": 1.0,
                "countries": ["DE"],
                "server_count": 1,
                "server_capacity": 8,
            }
        ],
        duration_hours=3.0,
        hour_weights=_single_hour_weights(),
    )
    config = modify_section(config, "server_metrics", enabled=True, interval_seconds=10.0)
    config = config.with_overrides(
        incidents=[
            {
                "server_id": "test-region-srv-001",
                "start_after_minutes": 10.0,
                "duration_minutes": 40.0,
                "capacity_factor": 0.5,
            }
        ]
    )
    sink = MemorySink()
    run_simulation(config, sink, speed=0.0)
    metrics: list[ServerMetricsEvent] = [
        record.event
        for record in sink.records
        if record.topic == SERVER_METRICS_TOPIC
    ]
    incident_start = config.start_time + timedelta(minutes=10)
    incident_end = incident_start + timedelta(minutes=40)
    before = [
        e
        for e in metrics
        if config.start_time <= e.event_time < incident_start
    ]
    during = [
        e
        for e in metrics
        if incident_start <= e.event_time < incident_end
    ]
    assert before and during
    assert max(e.payload.active_matches for e in before) == 2
    assert max(e.payload.active_matches for e in during) == 1
    assert max(e.payload.active_matches for e in during) > 0


def test_matchmaking_is_deterministic_across_topics() -> None:
    config = _match_ready_config(
        players=60,
        modes=[
            {
                "game_id": "arena",
                "mode": "casual_2v2",
                "max_team_size": 2,
                "ranked": False,
                "weight": 1.0,
            }
        ],
        duration_hours=1.5,
        hour_weights=_single_hour_weights(),
        session_minutes=(8.0, 12.0, 18.0),
    )
    config = modify_section(config, "server_metrics", enabled=True, interval_seconds=30.0)

    first = MemorySink()
    run_simulation(config, first, speed=0.0)
    second = MemorySink()
    run_simulation(config, second, speed=0.0)

    first_wire = [
        (record.topic, record.key, serialize_event(record.event))
        for record in first.records
    ]
    second_wire = [
        (record.topic, record.key, serialize_event(record.event))
        for record in second.records
    ]
    assert first_wire == second_wire
    assert any(record.topic == MATCH_TOPIC for record in first.records)
    assert any(record.topic == SERVER_METRICS_TOPIC for record in first.records)
