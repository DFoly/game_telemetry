"""Deterministic match gameplay simulation driven by hidden skill and cheater truth."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

from pydantic import BaseModel

from .contracts import (
    DamagePayload,
    DeathPayload,
    ItemUsePayload,
    KillPayload,
    ScorePayload,
    stable_uuid,
)
from .randomness import probabilities, rng_for
from .servers import server_modifiers
from .world import World

if TYPE_CHECKING:
    from .matchmaking import MatchRuntime


@dataclass(frozen=True, slots=True)
class PlannedGameplayEvent:
    event_type: str
    event_time: datetime
    natural_key: str
    payload: BaseModel


@dataclass(slots=True)
class GameplayPlan:
    winner_team_id: str
    events: list[PlannedGameplayEvent]
    team_scores: dict[str, int]


_EVENT_ORDER = {"damage": 0, "kill": 1, "death": 2, "score": 3, "item_use": 4}


def _clip(value: float, low: float, high: float) -> float:
    return max(low, min(high, value))


def _cheat_bonuses(world: World, player_id: str) -> dict[str, float]:
    truth = world.dims.hidden_truth[player_id]
    config = world.config.cheaters
    intensity = truth.cheat_intensity if truth.is_cheater else 0.0
    bonuses = {
        "accuracy": 0.0,
        "headshot": 0.0,
        "reaction_reduction_ms": 0.0,
        "pre_aim": 0.0,
        "kill": 0.0,
        "survival": 0.0,
        "power": 0.0,
    }
    if truth.cheater_type == "aim":
        bonuses["accuracy"] = config.aim_accuracy_bonus * intensity
        bonuses["headshot"] = config.aim_headshot_bonus * intensity
        bonuses["reaction_reduction_ms"] = config.aim_reaction_reduction_ms * intensity
        bonuses["kill"] = config.aim_kill_bonus * intensity
        bonuses["power"] = 0.5 * intensity
    elif truth.cheater_type == "info":
        bonuses["pre_aim"] = config.info_pre_aim_bonus * intensity
        bonuses["reaction_reduction_ms"] = config.info_reaction_reduction_ms * intensity
        bonuses["kill"] = config.info_kill_bonus * intensity
        bonuses["survival"] = config.info_survival_bonus * intensity
        bonuses["power"] = 0.35 * intensity
    return bonuses


def _payload_base(match: MatchRuntime, player: Any) -> dict[str, Any]:
    return {
        "player_id": player.player_id,
        "session_id": player.session_id,
        "match_id": match.match_id,
        "team_id": player.team_id,
        "game_id": match.game_id,
        "mode": match.mode,
        "region": match.region,
        "server_id": match.server_id,
    }


def build_match_gameplay_plan(world: World, match: MatchRuntime) -> GameplayPlan:
    """Pre-simulate one match into a deterministic list of gameplay events."""

    config = world.config.gameplay
    cheater_config = world.config.cheaters
    seed = world.config.seed
    rng = rng_for(seed, "gameplay_match", match.match_id)
    start_time = match.started_at or match.start_at
    duration = max(0.001, match.duration_seconds)
    duration_minutes = duration / 60.0

    team_ids = sorted({player.team_id for player in match.players})
    rosters: dict[str, list[Any]] = {
        team_id: [p for p in match.players if p.team_id == team_id]
        for team_id in team_ids
    }
    skills = {
        player.player_id: world.dims.hidden_truth[player.player_id].true_skill
        for player in match.players
    }
    cheats = {
        player.player_id: _cheat_bonuses(world, player.player_id)
        for player in match.players
    }

    modifiers = server_modifiers(world, match.server_id, start_time)
    server_cfg = world.config.server_metrics
    latency_ms = server_cfg.ping_base_ms + modifiers.latency_add_ms
    packet_loss_pct = (
        server_cfg.packet_loss_base_pct + modifiers.packet_loss_add_pct
    )
    latency_accuracy_penalty = (
        config.latency_accuracy_penalty_per_100ms * latency_ms / 100.0
    )
    loss_reaction_penalty = (
        config.packet_loss_reaction_penalty_ms_per_pct * packet_loss_pct
    )

    # Stronger teams (and cheater-boosted teams) tend to create more engagements.
    team_power = {
        team_id: sum(
            skills[p.player_id] + cheats[p.player_id]["power"]
            for p in rosters[team_id]
        )
        / max(1, len(rosters[team_id]))
        for team_id in team_ids
    }
    team_attack_weights = [pow(2.718281828, 0.28 * team_power[tid]) for tid in team_ids]
    team_attack_probs = probabilities(team_attack_weights)

    attacker_probs: dict[str, Any] = {}
    victim_probs: dict[str, Any] = {}
    for team_id in team_ids:
        attack_weights = [
            pow(
                2.718281828,
                0.22 * skills[p.player_id] + 0.15 * cheats[p.player_id]["power"],
            )
            for p in rosters[team_id]
        ]
        attacker_probs[team_id] = probabilities(attack_weights)
        victim_weights = [
            pow(
                2.718281828,
                -0.12 * skills[p.player_id] - cheats[p.player_id]["survival"],
            )
            for p in rosters[team_id]
        ]
        victim_probs[team_id] = probabilities(victim_weights)

    weapons = world.config.gameplay.weapon_weights
    weapon_probs = probabilities([item.weight for item in weapons])
    items = world.config.gameplay.item_weights
    item_probs = probabilities([item.weight for item in items])

    expected_engagements = (
        duration_minutes * len(match.players) * config.engagements_per_player_minute
    )
    engagement_count = max(
        1, int(round(expected_engagements * rng.uniform(0.85, 1.15)))
    )
    max_offset = max(0.001, duration - min(1.0, max(0.001, duration * 0.01)))
    offsets = sorted(rng.uniform(0.0, max_offset, size=engagement_count).tolist())

    planned: list[PlannedGameplayEvent] = []
    scores = {player.player_id: 0 for player in match.players}

    for index, offset in enumerate(offsets):
        event_time = start_time + timedelta(seconds=float(offset))
        attacker_team = team_ids[int(rng.choice(len(team_ids), p=team_attack_probs))]
        defender_team = next(
            (tid for tid in team_ids if tid != attacker_team), attacker_team
        )
        attacker_roster = rosters[attacker_team]
        victim_roster = rosters[defender_team]
        if not attacker_roster or not victim_roster or attacker_team == defender_team:
            # Degenerate single-team roster; no cross-team engagement is possible.
            break
        attacker = attacker_roster[
            int(rng.choice(len(attacker_roster), p=attacker_probs[attacker_team]))
        ]
        victim = victim_roster[
            int(rng.choice(len(victim_roster), p=victim_probs[defender_team]))
        ]
        attacker_truth = world.dims.hidden_truth[attacker.player_id]
        victim_truth = world.dims.hidden_truth[victim.player_id]
        attacker_cheat = cheats[attacker.player_id]
        victim_cheat = cheats[victim.player_id]

        accuracy = (
            config.accuracy_base
            + config.accuracy_skill_weight * attacker_truth.true_skill
            + attacker_cheat["accuracy"]
            - latency_accuracy_penalty
            + rng.uniform(-0.04, 0.04)
        )
        accuracy = _clip(accuracy, 0.05, 0.98)
        shots_fired = int(rng.integers(1, 6))
        shots_hit = int(rng.binomial(shots_fired, accuracy))

        headshot_chance = _clip(
            config.headshot_base
            + config.headshot_skill_weight * attacker_truth.true_skill
            + attacker_cheat["headshot"],
            0.0,
            0.98,
        )
        headshot_draw = float(rng.random())
        pre_aim_chance = _clip(
            config.pre_aim_base
            + config.pre_aim_skill_weight * attacker_truth.true_skill
            + attacker_cheat["pre_aim"],
            0.0,
            0.98,
        )
        pre_aimed = float(rng.random()) < pre_aim_chance
        reaction_mean = (
            config.reaction_base_ms
            - config.reaction_skill_reduction_ms * attacker_truth.true_skill
            - attacker_cheat["reaction_reduction_ms"]
            + loss_reaction_penalty
        )
        reaction_time_ms = max(
            40, int(round(rng.normal(reaction_mean, config.reaction_noise_ms)))
        )

        kill_probability = (
            config.kill_probability_base
            + config.kill_probability_skill_weight
            * (attacker_truth.true_skill - victim_truth.true_skill)
            + attacker_cheat["kill"]
            + 0.6 * (accuracy - config.accuracy_base)
            - 0.08 * victim_cheat["survival"]
        )
        lethal = float(rng.random()) < _clip(kill_probability, 0.03, 0.95)
        if lethal and shots_hit == 0:
            shots_hit = 1
        damage = int(
            rng.integers(
                config.kill_damage_min if lethal else config.damage_min,
                (config.kill_damage_max if lethal else config.damage_max) + 1,
            )
        )
        weapon = weapons[int(rng.choice(len(weapons), p=weapon_probs))].name
        headshot = bool(shots_hit > 0 and headshot_draw < headshot_chance)

        engagement_id = stable_uuid(
            "engagement", seed, match.match_id, f"{index:05d}"
        )
        prefix = f"{match.match_id}:{index:05d}"
        base = _payload_base(match, attacker)
        planned.append(
            PlannedGameplayEvent(
                event_type="damage",
                event_time=event_time,
                natural_key=f"{prefix}:damage:{attacker.player_id}",
                payload=DamagePayload(
                    **base,
                    engagement_id=engagement_id,
                    target_id=victim.player_id,
                    weapon=weapon,
                    damage=damage,
                    shots_fired=shots_fired,
                    shots_hit=shots_hit,
                    headshot=headshot,
                    reaction_time_ms=reaction_time_ms,
                    pre_aimed=pre_aimed,
                ),
            )
        )
        if lethal:
            scores[attacker.player_id] += config.score_per_kill
            planned.append(
                PlannedGameplayEvent(
                    event_type="kill",
                    event_time=event_time,
                    natural_key=f"{prefix}:kill:{attacker.player_id}",
                    payload=KillPayload(
                        **base,
                        engagement_id=engagement_id,
                        victim_id=victim.player_id,
                        weapon=weapon,
                        headshot=headshot,
                        reaction_time_ms=reaction_time_ms,
                        pre_aimed=pre_aimed,
                        shots_fired=shots_fired,
                        shots_hit=shots_hit,
                    ),
                )
            )
            planned.append(
                PlannedGameplayEvent(
                    event_type="death",
                    event_time=event_time,
                    natural_key=f"{prefix}:death:{victim.player_id}",
                    payload=DeathPayload(
                        **_payload_base(match, victim),
                        engagement_id=engagement_id,
                        killer_id=attacker.player_id,
                        weapon=weapon,
                        headshot=headshot,
                    ),
                )
            )
            planned.append(
                PlannedGameplayEvent(
                    event_type="score",
                    event_time=event_time,
                    natural_key=f"{prefix}:score:{attacker.player_id}",
                    payload=ScorePayload(
                        **base,
                        points=config.score_per_kill,
                        reason="kill",
                        score_after=scores[attacker.player_id],
                    ),
                )
            )

    item_lambda = duration_minutes * config.item_use_per_player_minute
    if item_lambda > 0:
        for player in match.players:
            uses = int(rng.poisson(item_lambda))
            for use_index in range(uses):
                offset = float(rng.uniform(0.0, max_offset))
                item = items[int(rng.choice(len(items), p=item_probs))].name
                planned.append(
                    PlannedGameplayEvent(
                        event_type="item_use",
                        event_time=start_time + timedelta(seconds=offset),
                        natural_key=(
                            f"{match.match_id}:item:{player.player_id}:{use_index:03d}"
                        ),
                        payload=ItemUsePayload(
                            **_payload_base(match, player),
                            item=item,
                            quantity=1,
                        ),
                    )
                )

    planned.sort(
        key=lambda event: (
            event.event_time,
            _EVENT_ORDER[event.event_type],
            event.natural_key,
        )
    )
    team_scores = {
        team_id: sum(scores[p.player_id] for p in rosters[team_id])
        for team_id in team_ids
    }
    team_strength = {
        team_id: sum(
            skills[p.player_id] + cheats[p.player_id]["power"]
            for p in rosters[team_id]
        )
        for team_id in team_ids
    }
    winner_team_id = max(
        team_ids,
        key=lambda team_id: (
            team_scores.get(team_id, 0),
            team_strength.get(team_id, 0.0),
            team_id,
        ),
    )
    return GameplayPlan(
        winner_team_id=winner_team_id,
        events=planned,
        team_scores=team_scores,
    )
