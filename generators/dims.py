"""Deterministic dimension and hidden-truth generation."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta

import numpy as np

from .config import ScenarioConfig
from .entities import Device, Dimensions, GameMode, Player, PlayerTruth, Server
from .randomness import probabilities, rng_for


def _weighted_index(rng: np.random.Generator, weights: list[float]) -> int:
    return int(rng.choice(len(weights), p=probabilities(weights)))


def _platform_attributes(
    config: ScenarioConfig,
    rng: np.random.Generator,
    platform_name: str,
    player_id: str,
    suffix: str,
) -> Device:
    platform = next(p for p in config.platforms if p.name == platform_name)
    operating_system = platform.operating_systems[int(rng.integers(len(platform.operating_systems)))]
    version = config.client_versions[_weighted_index(rng, [v.weight for v in config.client_versions])]
    return Device(
        device_id=f"{player_id}-{suffix}",
        player_id=player_id,
        platform=platform.name,
        operating_system=operating_system,
        client_version=version.name,
    )


def _generate_devices(config: ScenarioConfig, player: Player) -> list[Device]:
    rng = rng_for(config.seed, "devices", player.player_id)
    devices = [_platform_attributes(config, rng, player.platform, player.player_id, "d1")]
    if rng.random() < config.population.secondary_device_probability:
        platform_weights = [p.weight for p in config.platforms]
        secondary_platform = config.platforms[_weighted_index(rng, platform_weights)].name
        devices.append(_platform_attributes(config, rng, secondary_platform, player.player_id, "d2"))
    return devices


def _generate_player(
    config: ScenarioConfig,
    dims: Dimensions,
    player_id: str,
    account_created_at: datetime,
) -> None:
    rng = rng_for(config.seed, "player_attributes", player_id)

    region = config.regions[_weighted_index(rng, [r.weight for r in config.regions])]
    platform = config.platforms[_weighted_index(rng, [p.weight for p in config.platforms])]
    country = region.countries[int(rng.integers(len(region.countries)))]
    birth_bucket = config.population.birth_year_buckets[
        int(rng.integers(len(config.population.birth_year_buckets)))
    ]
    plans = config.population.plan_weights
    plan = plans[_weighted_index(rng, [p.weight for p in plans])].name

    tier = config.activity_tiers[_weighted_index(rng, [t.weight for t in config.activity_tiers])]
    segments = config.lifetime_segments
    segment = segments[_weighted_index(rng, [s.weight for s in segments])]
    lifetime_days = int(rng.integers(segment.min_days, segment.max_days + 1))
    true_skill = float(np.clip(rng.normal(0.0, 1.0), -3.0, 3.0))
    cheater_type = "none"
    cheat_intensity = 0.0
    if config.cheaters.enabled:
        cheat_rng = rng_for(config.seed, "cheater", player_id)
        if float(cheat_rng.random()) < config.cheaters.prevalence:
            cheater_type = (
                "aim" if float(cheat_rng.random()) < config.cheaters.aim_share else "info"
            )
            cheat_intensity = float(
                cheat_rng.uniform(config.cheaters.intensity_min, config.cheaters.intensity_max)
            )

    player = Player(
        player_id=player_id,
        region=region.name,
        country=country,
        platform=platform.name,
        account_created_at=account_created_at,
        birth_year_bucket=birth_bucket,
        email_hash=hashlib.sha256(f"{config.seed}:{player_id}:example.invalid".encode()).hexdigest(),
        plan=plan,
    )
    dims.players[player_id] = player
    dims.players_by_region[region.name].append(player)
    dims.devices_by_player[player_id] = _generate_devices(config, player)
    dims.hidden_truth[player_id] = PlayerTruth(
        player_id=player_id,
        true_skill=round(true_skill, 5),
        activity_tier=tier.name,
        lifetime_days=lifetime_days,
        cheater_type=cheater_type,
        cheat_intensity=round(cheat_intensity, 5),
    )


def generate_dimensions(config: ScenarioConfig) -> Dimensions:
    """Generate players, devices, servers and modes plus hidden player truth.

    Existing accounts are spread over the configured history window before the
    simulation starts. New signups are spread through the simulation window.
    """

    dims = Dimensions(players_by_region={region.name: [] for region in config.regions})

    for region in config.regions:
        for index in range(1, region.server_count + 1):
            dims.servers.append(
                Server(
                    server_id=f"{region.name}-srv-{index:03d}",
                    region=region.name,
                    capacity=region.server_capacity,
                )
            )

    for mode in config.modes:
        dims.modes.append(
            GameMode(
                game_id=mode.game_id,
                mode=mode.mode,
                max_team_size=mode.max_team_size,
                ranked=mode.ranked,
            )
        )

    existing_rng = rng_for(config.seed, "population", "existing_signup_times")
    history_seconds = config.population.history_days * 86_400.0
    next_index = 1
    for _ in range(config.population.existing_players):
        age_seconds = float(existing_rng.uniform(0.0, history_seconds))
        created_at = (config.start_time - timedelta(seconds=age_seconds)).astimezone(UTC)
        player_id = f"p_{next_index:06d}"
        _generate_player(config, dims, player_id, created_at)
        next_index += 1

    duration_seconds = config.duration_hours * 3_600.0
    signup_count = round(config.population.signups_per_day * duration_seconds / 86_400.0)
    if signup_count > 0:
        signup_rng = rng_for(config.seed, "population", "new_signup_times")
        start_epoch = config.start_time.timestamp()
        offsets = np.sort(signup_rng.uniform(0.0, duration_seconds, size=signup_count))
        for offset in offsets:
            created_at = datetime.fromtimestamp(start_epoch + float(offset), tz=UTC)
            player_id = f"p_{next_index:06d}"
            _generate_player(config, dims, player_id, created_at)
            next_index += 1

    return dims
