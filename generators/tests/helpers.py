"""Shared builders for small deterministic test scenarios."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from generators.config import ScenarioConfig, load_config

HOUR_WEIGHTS = [
    0.018,
    0.012,
    0.008,
    0.005,
    0.004,
    0.006,
    0.010,
    0.015,
    0.025,
    0.035,
    0.040,
    0.045,
    0.050,
    0.052,
    0.055,
    0.060,
    0.070,
    0.085,
    0.110,
    0.130,
    0.135,
    0.100,
    0.060,
    0.035,
]


def tiny_config(**overrides: Any) -> ScenarioConfig:
    """A small single-region UTC scenario with all configuration valid."""

    data = load_config().model_dump(mode="python")
    data.update(
        {
            "seed": 11,
            "producer_id": "test",
            "start_time": datetime(2026, 1, 5, 0, 0, tzinfo=UTC),
            "duration_hours": 48.0,
            "warmup_minutes": 0,
            "regions": [
                {
                    "name": "test-region",
                    "timezone": "UTC",
                    "weight": 1.0,
                    "countries": ["DE"],
                    "server_count": 1,
                    "server_capacity": 100,
                }
            ],
            "platforms": [{"name": "pc", "weight": 1.0, "operating_systems": ["Linux"]}],
            "client_versions": [{"name": "1.0.0", "weight": 1.0}],
            "modes": [
                {
                    "game_id": "arena",
                    "mode": "casual_5v5",
                    "max_team_size": 5,
                    "ranked": False,
                    "weight": 1.0,
                }
            ],
            "population": {
                "existing_players": 100,
                "history_days": 1,
                "signups_per_day": 0,
                "secondary_device_probability": 0.0,
                "plan_weights": [{"name": "free", "weight": 1.0}],
                "birth_year_buckets": ["1990-1999"],
            },
            "activity_tiers": [
                {
                    "name": "all",
                    "weight": 1.0,
                    "daily_play_probability": 1.0,
                    "session_count_probs": [1.0],
                }
            ],
            "lifetime_segments": [
                {"name": "long", "weight": 1.0, "min_days": 10, "max_days": 10}
            ],
            "session": {
                "min_minutes": 2,
                "median_minutes": 15,
                "sigma": 0.2,
                "max_minutes": 30,
                "heartbeat_interval_seconds": 120,
                "heartbeat_jitter_seconds": 2,
                "rest_min_seconds": 60,
                "rest_max_seconds": 120,
            },
            "hour_weights": HOUR_WEIGHTS,
            "weekend_activity_multiplier": 1.0,
            "delivery": {"min_ingest_delay_ms": 1, "max_ingest_delay_ms": 5},
            "matchmaking": {
                "enabled": False,
                "queue_probability": 0.55,
                "queue_delay_min_seconds": 5.0,
                "queue_delay_max_seconds": 60.0,
                "post_match_delay_min_seconds": 15.0,
                "post_match_delay_max_seconds": 180.0,
                "tick_seconds": 2.0,
                "skill_window_initial": 0.5,
                "skill_window_max": 2.5,
                "skill_window_expansion_per_second": 0.03,
                "max_queue_seconds": 300.0,
                "match_start_delay_seconds": 6.0,
                "match_duration_min_seconds": 480.0,
                "match_duration_max_seconds": 1800.0,
            },
            "server_metrics": {
                "enabled": False,
                "interval_seconds": 30.0,
                "cpu_base_pct": 6.0,
                "cpu_load_span_pct": 70.0,
                "cpu_noise_pct": 1.5,
                "tick_rate_base_hz": 60.0,
                "tick_rate_load_drop_hz": 6.0,
                "tick_rate_noise_hz": 0.4,
                "ping_base_ms": 22.0,
                "ping_load_span_ms": 25.0,
                "ping_noise_ms": 4.0,
                "packet_loss_base_pct": 0.15,
                "packet_loss_load_span_pct": 1.2,
                "packet_loss_noise_pct": 0.15,
            },
            "gameplay": {"enabled": False},
            "cheaters": {"enabled": False},
            "purchases": {"enabled": False},
            "reports": {"enabled": False},
            "incidents": [],
        }
    )
    data.update(overrides)
    return ScenarioConfig.model_validate(data)


def modify_section(config: ScenarioConfig, section: str, **updates: Any) -> ScenarioConfig:
    nested = getattr(config, section)
    if hasattr(nested, "model_copy"):
        replaced = nested.model_copy(update=updates)
    elif isinstance(nested, list) and nested and hasattr(nested[0], "model_copy"):
        replaced = [item.model_copy(update=updates) for item in nested]
    else:
        raise TypeError(f"cannot update section {section!r} with {type(nested).__name__}")
    return config.with_overrides(**{section: replaced})
