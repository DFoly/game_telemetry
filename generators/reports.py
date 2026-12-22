"""Post-match player reports driven by hidden cheater truth."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

from .contracts import PlayerReportPayload
from .randomness import probabilities, rng_for
from .world import World

if TYPE_CHECKING:
    from .config import WeightedItem
    from .matchmaking import MatchRuntime


def _weighted_name(rng: Any, items: list[WeightedItem]) -> str:
    weights = probabilities([item.weight for item in items])
    return items[int(rng.choice(len(items), p=weights))].name


def schedule_match_reports(
    world: World,
    match: MatchRuntime,
    ended_at: datetime,
) -> None:
    """Schedule occasional post-match reports, mostly aimed at cheaters."""

    config = world.config.reports
    if not config.enabled:
        return

    for reporter in match.players:
        opponents = [
            player
            for player in match.players
            if player.team_id != reporter.team_id
        ]
        if not opponents:
            continue
        rng = rng_for(
            world.config.seed,
            "report",
            match.match_id,
            reporter.player_id,
        )
        target_weights = [
            config.cheater_target_weight
            if world.dims.hidden_truth[target.player_id].is_cheater
            else 1.0
            for target in opponents
        ]
        if sum(target_weights) <= 0:
            target_weights = [1.0] * len(opponents)
        target = opponents[
            int(rng.choice(len(opponents), p=probabilities(target_weights)))
        ]
        target_truth = world.dims.hidden_truth[target.player_id]
        probability = config.report_probability
        if target_truth.is_cheater:
            probability *= config.cheater_report_multiplier
        if float(rng.random()) >= min(1.0, probability):
            continue

        reason_items = (
            config.cheater_reason_weights
            if target_truth.is_cheater
            else config.reason_weights
        )
        reason = _weighted_name(rng, reason_items)
        delay_seconds = float(
            rng.uniform(config.delay_min_seconds, config.delay_max_seconds)
        )
        report_time = ended_at + timedelta(seconds=delay_seconds)
        if report_time >= world.run_end:
            continue
        payload = PlayerReportPayload(
            reporter_id=reporter.player_id,
            target_id=target.player_id,
            match_id=match.match_id,
            game_id=match.game_id,
            mode=match.mode,
            region=match.region,
            reason=reason,
            source="post_match",
        )
        world.emit_report_event(
            natural_key=(
                f"{match.match_id}:{reporter.player_id}:{target.player_id}:report"
            ),
            event_time=report_time,
            payload=payload,
        )
