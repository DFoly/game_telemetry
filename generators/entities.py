"""Entity records for dimensions and hidden simulation truth."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime


@dataclass(frozen=True, slots=True)
class Player:
    player_id: str
    region: str
    country: str
    platform: str
    account_created_at: datetime
    birth_year_bucket: str
    email_hash: str
    plan: str


@dataclass(frozen=True, slots=True)
class Device:
    device_id: str
    player_id: str
    platform: str
    operating_system: str
    client_version: str


@dataclass(frozen=True, slots=True)
class GameMode:
    game_id: str
    mode: str
    max_team_size: int
    ranked: bool


@dataclass(frozen=True, slots=True)
class Server:
    server_id: str
    region: str
    capacity: int


@dataclass(frozen=True, slots=True)
class PlayerTruth:
    """Attributes used to drive behaviour; never written to event topics."""

    player_id: str
    true_skill: float
    activity_tier: str
    lifetime_days: int
    cheater_type: str = "none"
    cheat_intensity: float = 0.0

    @property
    def is_cheater(self) -> bool:
        return self.cheater_type != "none"


@dataclass(slots=True)
class Dimensions:
    players: dict[str, Player] = field(default_factory=dict)
    players_by_region: dict[str, list[Player]] = field(default_factory=dict)
    devices_by_player: dict[str, list[Device]] = field(default_factory=dict)
    servers: list[Server] = field(default_factory=list)
    modes: list[GameMode] = field(default_factory=list)
    hidden_truth: dict[str, PlayerTruth] = field(default_factory=dict)
