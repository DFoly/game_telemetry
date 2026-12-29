"""Shared dimension table names, keys and public columns.

Kept dependency-free so Spark jobs can import it inside the Spark image.
"""

from __future__ import annotations

from types import MappingProxyType

DIMENSION_TABLES = ("players", "devices", "game_modes", "servers")

PRIMARY_KEYS = MappingProxyType(
    {
        "players": ("player_id",),
        "devices": ("device_id",),
        "game_modes": ("game_id", "mode"),
        "servers": ("server_id",),
    }
)

DIMENSION_COLUMNS = MappingProxyType(
    {
        "players": (
            "player_id",
            "region",
            "country",
            "platform",
            "account_created_at",
            "birth_year_bucket",
            "email_hash",
            "plan",
        ),
        "devices": (
            "device_id",
            "player_id",
            "platform",
            "operating_system",
            "client_version",
        ),
        "game_modes": ("game_id", "mode", "max_team_size", "ranked"),
        "servers": ("server_id", "region", "capacity"),
    }
)

SOURCE_TABLES = MappingProxyType(
    {table: f"dims.{table}" for table in DIMENSION_TABLES}
)
