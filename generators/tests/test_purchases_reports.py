"""Purchase and player-report generation checks."""

from __future__ import annotations

from collections import Counter, defaultdict
from datetime import UTC, datetime

from generators.config import ScenarioConfig
from generators.contracts import (
    MATCH_TOPIC,
    PURCHASES_TOPIC,
    REPORTS_TOPIC,
    SESSION_TOPIC,
    MatchEvent,
    PlayerReportEvent,
    PurchaseEvent,
    parse_event,
    serialize_event,
)
from generators.runner import run_simulation
from generators.sinks import MemorySink
from generators.tests.helpers import modify_section, tiny_config
from generators.validation import (
    validate_match_events,
    validate_purchase_events,
    validate_report_events,
    validate_session_events,
)

HIDDEN_FIELDS = {
    "true_skill",
    "cheater_type",
    "cheat_intensity",
    "activity_tier",
    "lifetime_days",
}


def _scenario() -> ScenarioConfig:
    weights = [0.0] * 24
    weights[18] = 1.0
    weights[19] = 0.5
    config = tiny_config()
    config = config.with_overrides(
        start_time=datetime(2026, 1, 5, 18, 0, tzinfo=UTC),
        duration_hours=2.5,
        hour_weights=weights,
        modes=[
            {
                "game_id": "arena",
                "mode": "casual_2v2",
                "max_team_size": 2,
                "ranked": False,
                "weight": 1.0,
            }
        ],
    )
    config = modify_section(config, "population", existing_players=120)
    config = modify_section(
        config,
        "session",
        min_minutes=20,
        median_minutes=30,
        sigma=0.15,
        max_minutes=40,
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
        post_match_delay_min_seconds=0.0,
        post_match_delay_max_seconds=5.0,
        tick_seconds=1.0,
        max_queue_seconds=120.0,
        match_start_delay_seconds=1.0,
        match_duration_min_seconds=480.0,
        match_duration_max_seconds=600.0,
    )
    config = modify_section(
        config,
        "gameplay",
        enabled=True,
        engagements_per_player_minute=0.6,
    )
    config = modify_section(
        config,
        "cheaters",
        enabled=True,
        prevalence=0.35,
        aim_share=0.5,
        intensity_min=0.8,
        intensity_max=1.2,
    )
    config = modify_section(
        config,
        "purchases",
        enabled=True,
        session_purchase_probability=0.8,
        max_purchases_per_session=2,
        plan_multipliers={"free": 1.0, "plus": 2.0},
        activity_multipliers={"all": 1.0},
        refund_probability=0.5,
        refund_delay_min_minutes=1.0,
        refund_delay_max_minutes=10.0,
        currency_by_region={"test-region": "EUR"},
    )
    config = modify_section(
        config,
        "reports",
        enabled=True,
        report_probability=0.35,
        cheater_target_weight=8.0,
        cheater_report_multiplier=10.0,
        delay_min_seconds=5.0,
        delay_max_seconds=60.0,
    )
    return config


def test_purchases_and_refunds_are_valid_and_linked_to_sessions() -> None:
    config = _scenario()
    sink = MemorySink()
    world = run_simulation(config, sink, speed=0.0)
    grouped: dict[str, list[object]] = defaultdict(list)
    for record in sink.records:
        grouped[record.topic].append(record.event)

    sessions = grouped[SESSION_TOPIC]
    matches: list[MatchEvent] = grouped[MATCH_TOPIC]  # type: ignore[assignment]
    purchases: list[PurchaseEvent] = grouped[PURCHASES_TOPIC]  # type: ignore[assignment]
    assert sessions and matches and purchases

    purchase_ids = {
        event.payload.transaction_id
        for event in purchases
        if event.event_type == "purchase"
    }
    refund_ids = {
        event.payload.transaction_id
        for event in purchases
        if event.event_type == "refund"
    }
    assert purchase_ids
    assert refund_ids
    assert refund_ids <= purchase_ids

    assert validate_session_events(sessions, require_complete=False) == []
    assert validate_match_events(matches, world.dims, require_complete=False) == []
    assert (
        validate_purchase_events(
            purchases,
            sessions,
            world.dims,
            config=config,
            require_complete=False,
        )
        == []
    )

    for record in sink.records:
        if record.topic != PURCHASES_TOPIC:
            continue
        assert record.key == record.event.payload.player_id
        assert parse_event(record.topic, serialize_event(record.event)) == record.event
        serialized = serialize_event(record.event).decode("utf-8")
        for hidden_field in HIDDEN_FIELDS:
            assert hidden_field not in serialized

    purchase_events = [e for e in purchases if e.event_type == "purchase"]
    assert all(event.payload.currency == "EUR" for event in purchase_events)
    assert {event.payload.payment_method for event in purchase_events} <= {
        "card",
        "wallet",
        "store_credit",
    }


def test_reports_target_opponents_and_cheaters_get_more_reports() -> None:
    config = _scenario()
    sink = MemorySink()
    world = run_simulation(config, sink, speed=0.0)
    grouped: dict[str, list[object]] = defaultdict(list)
    for record in sink.records:
        grouped[record.topic].append(record.event)

    matches: list[MatchEvent] = grouped[MATCH_TOPIC]  # type: ignore[assignment]
    reports: list[PlayerReportEvent] = grouped[REPORTS_TOPIC]  # type: ignore[assignment]
    assert reports
    assert (
        validate_report_events(
            reports,
            matches,
            world.dims,
            config=config,
            require_complete=False,
        )
        == []
    )

    match_players: dict[str, set[str]] = defaultdict(set)
    match_teams: dict[str, dict[str, str]] = defaultdict(dict)
    for event in matches:
        if event.event_type == "match_started":
            match_id = event.payload.match_id
            match_players[match_id].add(event.payload.player_id)
            match_teams[match_id][event.payload.player_id] = event.payload.team_id

    reports_per_target: Counter[str] = Counter()
    participants: set[str] = set()
    for match_id, players in match_players.items():
        participants.update(players)
    for event in reports:
        payload = event.payload
        assert payload.reporter_id in match_players[payload.match_id]
        assert payload.target_id in match_players[payload.match_id]
        assert payload.reporter_id != payload.target_id
        assert (
            match_teams[payload.match_id][payload.reporter_id]
            != match_teams[payload.match_id][payload.target_id]
        )
        reports_per_target[payload.target_id] += 1
        assert parse_event(REPORTS_TOPIC, serialize_event(event)) == event
        serialized = serialize_event(event).decode("utf-8")
        for hidden_field in HIDDEN_FIELDS:
            assert hidden_field not in serialized

    cheaters = [
        player_id
        for player_id in participants
        if world.dims.hidden_truth[player_id].is_cheater
    ]
    normals = [
        player_id
        for player_id in participants
        if not world.dims.hidden_truth[player_id].is_cheater
    ]
    assert cheaters and normals
    mean_cheater_reports = sum(reports_per_target[p] for p in cheaters) / len(cheaters)
    mean_normal_reports = sum(reports_per_target[p] for p in normals) / len(normals)
    assert mean_cheater_reports > mean_normal_reports * 3.0
