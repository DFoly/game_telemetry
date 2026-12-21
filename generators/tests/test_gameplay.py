"""Gameplay, skill and cheater separation checks."""

from __future__ import annotations

from collections import defaultdict
from datetime import UTC, datetime

import numpy as np

from generators.config import ScenarioConfig
from generators.contracts import (
    GAMEPLAY_TOPIC,
    MATCH_TOPIC,
    SERVER_METRICS_TOPIC,
    SESSION_TOPIC,
    GameplayEvent,
    MatchEvent,
    serialize_event,
)
from generators.runner import run_simulation
from generators.sinks import MemorySink
from generators.tests.helpers import modify_section, tiny_config
from generators.validation import (
    gameplay_player_features,
    validate_gameplay_events,
    validate_match_events,
)

HIDDEN_FIELDS = {
    "true_skill",
    "cheater_type",
    "cheat_intensity",
    "activity_tier",
    "lifetime_days",
}

FORBIDDEN_GEOMETRY_FIELDS = {
    "position",
    "position_sample",
    "coordinates",
    "x",
    "y",
    "z",
}


def _two_hour_weights() -> list[float]:
    weights = [0.0] * 24
    weights[18] = 1.0
    weights[19] = 0.5
    return weights


def _single_hour_weights() -> list[float]:
    weights = [0.0] * 24
    weights[18] = 1.0
    return weights


def _gameplay_scenario(
    *,
    players: int = 120,
    duration_hours: float = 2.5,
    hour_weights: list[float] | None = None,
    session_minutes: tuple[float, float, float] = (20.0, 30.0, 40.0),
    cheater_prevalence: float = 0.0,
    aim_share: float = 0.5,
) -> ScenarioConfig:
    config = tiny_config()
    config = config.with_overrides(
        start_time=datetime(2026, 1, 5, 18, 0, tzinfo=UTC),
        duration_hours=duration_hours,
        hour_weights=hour_weights or _two_hour_weights(),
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
    config = modify_section(config, "population", existing_players=players)
    min_minutes, median_minutes, max_minutes = session_minutes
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
        enabled=cheater_prevalence > 0.0,
        prevalence=cheater_prevalence,
        aim_share=aim_share,
        intensity_min=0.8,
        intensity_max=1.2,
    )
    return config


def _by_topic(sink: MemorySink) -> dict[str, list[object]]:
    grouped: dict[str, list[object]] = defaultdict(list)
    for record in sink.records:
        grouped[record.topic].append(record.event)
    return grouped


def test_gameplay_lifecycle_contracts_and_validation() -> None:
    config = _gameplay_scenario()
    sink = MemorySink()
    world = run_simulation(config, sink, speed=0.0)
    grouped = _by_topic(sink)
    sessions = grouped[SESSION_TOPIC]
    matches: list[MatchEvent] = grouped[MATCH_TOPIC]  # type: ignore[assignment]
    gameplay: list[GameplayEvent] = grouped[GAMEPLAY_TOPIC]  # type: ignore[assignment]

    assert sessions and matches and gameplay
    event_types = {event.event_type for event in gameplay}
    assert {
        "damage",
        "kill",
        "death",
        "score",
        "item_use",
    } <= event_types
    assert validate_match_events(matches, world.dims, require_complete=True) == []
    assert (
        validate_gameplay_events(
            gameplay,
            matches,
            world.dims,
            config=config,
            require_complete=True,
        )
        == []
    )

    for record in sink.records:
        serialized = serialize_event(record.event)
        assert record.event.model_validate_json(serialized) == record.event
        if record.topic == GAMEPLAY_TOPIC:
            assert record.key == record.event.payload.player_id
            payload_fields = set(record.event.payload.model_dump())
            assert not payload_fields & HIDDEN_FIELDS
            assert not payload_fields & FORBIDDEN_GEOMETRY_FIELDS
            text = serialized.decode("utf-8")
            for hidden_field in HIDDEN_FIELDS:
                assert hidden_field not in text

    # Match winners are derived from the simulated gameplay score.
    ended_by_match: dict[str, list[MatchEvent]] = defaultdict(list)
    score_by_team: dict[tuple[str, str], int] = defaultdict(int)
    for event in matches:
        if event.event_type == "match_ended":
            ended_by_match[event.payload.match_id].append(event)
    for event in gameplay:
        if event.event_type == "score":
            score_by_team[(event.payload.match_id, event.payload.team_id)] += (
                event.payload.points
            )
    assert ended_by_match
    for match_id, ended in ended_by_match.items():
        winners = {event.payload.team_id for event in ended if event.payload.won}
        losers = {event.payload.team_id for event in ended if not event.payload.won}
        assert len(winners) == 1 and len(losers) == 1
        winner = next(iter(winners))
        loser = next(iter(losers))
        assert score_by_team[(match_id, winner)] >= score_by_team[(match_id, loser)]


def test_higher_skill_players_perform_better() -> None:
    config = _gameplay_scenario()
    sink = MemorySink()
    world = run_simulation(config, sink, speed=0.0)
    gameplay: list[GameplayEvent] = [
        record.event
        for record in sink.records
        if record.topic == GAMEPLAY_TOPIC
    ]
    features = gameplay_player_features(gameplay)
    active = [
        feature
        for feature in features.values()
        if feature.damage_events >= 5
    ]
    assert len(active) >= 30

    skills = np.array(
        [world.dims.hidden_truth[f.player_id].true_skill for f in active]
    )
    accuracy = np.array([f.accuracy for f in active])
    kills = np.array([f.kills for f in active])
    assert float(np.corrcoef(skills, accuracy)[0, 1]) > 0.35
    assert float(np.corrcoef(skills, kills)[0, 1]) > 0.25

    median = float(np.median(skills))
    high = [f for f, skill in zip(active, skills) if skill >= median]
    low = [f for f, skill in zip(active, skills) if skill < median]
    mean_high_accuracy = sum(f.accuracy for f in high) / len(high)
    mean_low_accuracy = sum(f.accuracy for f in low) / len(low)
    mean_high_kills = sum(f.kills for f in high) / len(high)
    mean_low_kills = sum(f.kills for f in low) / len(low)
    assert mean_high_accuracy > mean_low_accuracy + 0.05
    assert mean_high_kills > mean_low_kills * 1.2


def test_cheater_types_show_separated_observable_metrics() -> None:
    config = _gameplay_scenario(cheater_prevalence=0.35, aim_share=0.5)
    sink = MemorySink()
    world = run_simulation(config, sink, speed=0.0)
    gameplay: list[GameplayEvent] = [
        record.event
        for record in sink.records
        if record.topic == GAMEPLAY_TOPIC
    ]
    features = gameplay_player_features(gameplay)
    groups: dict[str, list[object]] = defaultdict(list)
    for player_id, feature in features.items():
        if feature.damage_events < 5:
            continue
        truth = world.dims.hidden_truth[player_id]
        groups[truth.cheater_type].append(feature)

    assert len(groups["aim"]) >= 5
    assert len(groups["info"]) >= 5
    assert len(groups["none"]) >= 20

    def mean(group: str, attribute: str) -> float:
        values = [getattr(feature, attribute) for feature in groups[group]]
        return sum(values) / len(values)

    normal_accuracy = mean("none", "accuracy")
    normal_headshot = mean("none", "headshot_rate")
    normal_pre_aim = mean("none", "pre_aim_rate")
    normal_reaction = mean("none", "mean_reaction_ms")

    assert mean("aim", "accuracy") > normal_accuracy + 0.10
    assert mean("aim", "headshot_rate") > normal_headshot + 0.15
    assert mean("aim", "mean_reaction_ms") < normal_reaction - 30.0
    assert mean("info", "pre_aim_rate") > normal_pre_aim + 0.25
    assert mean("aim", "pre_aim_rate") < mean("info", "pre_aim_rate")

    matches: list[MatchEvent] = [
        record.event
        for record in sink.records
        if record.topic == MATCH_TOPIC
    ]
    assert (
        validate_gameplay_events(
            gameplay,
            matches,
            world.dims,
            config=config,
            require_complete=True,
        )
        == []
    )


def test_gameplay_is_deterministic_across_all_topics() -> None:
    config = _gameplay_scenario(
        players=60,
        duration_hours=1.5,
        hour_weights=_single_hour_weights(),
        session_minutes=(8.0, 12.0, 18.0),
        cheater_prevalence=0.2,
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
    assert any(record.topic == GAMEPLAY_TOPIC for record in first.records)
    assert any(record.topic == MATCH_TOPIC for record in first.records)
    assert any(record.topic == SERVER_METRICS_TOPIC for record in first.records)
