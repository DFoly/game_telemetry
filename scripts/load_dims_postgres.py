#!/usr/bin/env python3
"""Deterministically load generated dimensions into Postgres ``dims`` tables.

The loader mirrors public generator dimensions only. Hidden ``PlayerTruth``
fields are never read or written. A refresh runs in one transaction: staging
rows are upserted into the four ``dims`` tables and keys absent from the
scenario are removed, so reruns converge on the same Postgres state.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from generators.config import ScenarioConfig, load_config  # noqa: E402
from generators.dims import generate_dimensions  # noqa: E402

SCHEMA_PATH = ROOT / "scripts" / "postgres_dims_schema.sql"
DEFAULT_CONFIG = ROOT / "generators" / "scenarios" / "demo.yaml"

PLAYER_COLUMNS = (
    "player_id",
    "region",
    "country",
    "platform",
    "account_created_at",
    "birth_year_bucket",
    "email_hash",
    "plan",
)
DEVICE_COLUMNS = (
    "device_id",
    "player_id",
    "platform",
    "operating_system",
    "client_version",
)
MODE_COLUMNS = ("game_id", "mode", "max_team_size", "ranked")
SERVER_COLUMNS = ("server_id", "region", "capacity")

COLUMNS: Mapping[str, tuple[str, ...]] = {
    "players": PLAYER_COLUMNS,
    "devices": DEVICE_COLUMNS,
    "game_modes": MODE_COLUMNS,
    "servers": SERVER_COLUMNS,
}
PRIMARY_KEYS: Mapping[str, tuple[str, ...]] = {
    "players": ("player_id",),
    "devices": ("device_id",),
    "game_modes": ("game_id", "mode"),
    "servers": ("server_id",),
}
LOAD_ORDER = ("players", "devices", "game_modes", "servers")


@dataclass(frozen=True, slots=True)
class DimensionRows:
    players: tuple[tuple[Any, ...], ...]
    devices: tuple[tuple[Any, ...], ...]
    game_modes: tuple[tuple[Any, ...], ...]
    servers: tuple[tuple[Any, ...], ...]

    def counts(self) -> dict[str, int]:
        return {
            "players": len(self.players),
            "devices": len(self.devices),
            "game_modes": len(self.game_modes),
            "servers": len(self.servers),
        }

    def as_mapping(self) -> dict[str, tuple[tuple[Any, ...], ...]]:
        return {
            "players": self.players,
            "devices": self.devices,
            "game_modes": self.game_modes,
            "servers": self.servers,
        }


def dimension_rows(config: ScenarioConfig) -> DimensionRows:
    """Return deterministic public dimension rows derived from the scenario."""

    dims = generate_dimensions(config)
    players = tuple(
        (
            player.player_id,
            player.region,
            player.country,
            player.platform,
            player.account_created_at,
            player.birth_year_bucket,
            player.email_hash,
            player.plan,
        )
        for player in sorted(dims.players.values(), key=lambda item: item.player_id)
    )
    devices = tuple(
        (
            device.device_id,
            device.player_id,
            device.platform,
            device.operating_system,
            device.client_version,
        )
        for device in sorted(
            (device for group in dims.devices_by_player.values() for device in group),
            key=lambda item: item.device_id,
        )
    )
    modes = tuple(
        (mode.game_id, mode.mode, mode.max_team_size, mode.ranked)
        for mode in sorted(dims.modes, key=lambda item: (item.game_id, item.mode))
    )
    servers = tuple(
        (server.server_id, server.region, server.capacity)
        for server in sorted(dims.servers, key=lambda item: item.server_id)
    )
    return DimensionRows(
        players=players,
        devices=devices,
        game_modes=modes,
        servers=servers,
    )


def _load_dotenv(path: Path = ROOT / ".env") -> None:
    if not path.exists():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip("\"'"))


def connection_settings() -> dict[str, Any]:
    return {
        "host": os.environ.get("POSTGRES_HOST", "localhost"),
        "port": int(os.environ.get("POSTGRES_PORT", "5433")),
        "user": os.environ.get("POSTGRES_USER", "postgres"),
        "password": os.environ.get("POSTGRES_PASSWORD", "postgres123"),
        "dbname": os.environ.get("POSTGRES_DB", "game"),
    }


def _upsert_statement(table: str) -> str:
    columns = COLUMNS[table]
    keys = PRIMARY_KEYS[table]
    quoted = ", ".join(columns)
    placeholders = ", ".join(["%s"] * len(columns))
    conflict = ", ".join(keys)
    updates = ", ".join(
        f"{column} = EXCLUDED.{column}"
        for column in columns
        if column not in keys
    )
    if not updates:
        return (
            f"INSERT INTO dims.{table} ({quoted}) VALUES ({placeholders}) "
            f"ON CONFLICT ({conflict}) DO NOTHING"
        )
    return (
        f"INSERT INTO dims.{table} ({quoted}) VALUES ({placeholders}) "
        f"ON CONFLICT ({conflict}) DO UPDATE SET {updates}"
    )


def _delete_missing_statement(table: str, stage_table: str) -> str:
    keys = PRIMARY_KEYS[table]
    target_predicate = " AND ".join(
        f"target.{key} = stage.{key}" for key in keys
    )
    return (
        f"DELETE FROM dims.{table} AS target "
        f"WHERE NOT EXISTS ("
        f"SELECT 1 FROM {stage_table} AS stage WHERE {target_predicate})"
    )


def refresh_dimensions(
    conn,
    config: ScenarioConfig,
) -> dict[str, int]:
    """Atomically mirror generated dimensions into ``dims`` tables."""

    rows = dimension_rows(config).as_mapping()
    for table, table_rows in rows.items():
        if table_rows and len(table_rows[0]) != len(COLUMNS[table]):
            raise ValueError(f"{table} rows do not match schema columns")

    schema_sql = SCHEMA_PATH.read_text(encoding="utf-8")
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(schema_sql)

            for table in LOAD_ORDER:
                columns = COLUMNS[table]
                stage = f"_stage_{table}"
                quoted = ", ".join(columns)
                cur.execute(
                    f"CREATE TEMP TABLE {stage} "
                    f"(LIKE dims.{table} INCLUDING DEFAULTS) ON COMMIT DROP"
                )
                if rows[table]:
                    placeholders = ", ".join(["%s"] * len(columns))
                    cur.executemany(
                        f"INSERT INTO {stage} ({quoted}) VALUES ({placeholders})",
                        rows[table],
                    )
                cur.executemany(_upsert_statement(table), rows[table])

            # Remove children before parents so foreign keys stay satisfied.
            for table in ("devices", "players", "game_modes", "servers"):
                cur.execute(_delete_missing_statement(table, f"_stage_{table}"))

            for table in LOAD_ORDER:
                cur.execute(f"SELECT count(*) FROM dims.{table}")
                actual = cur.fetchone()[0]
                expected = len(rows[table])
                if actual != expected:
                    raise RuntimeError(
                        f"dims.{table} has {actual} rows after refresh, expected {expected}"
                    )

            cur.execute(
                "SELECT count(*) FROM dims.devices d "
                "LEFT JOIN dims.players p ON p.player_id = d.player_id "
                "WHERE p.player_id IS NULL"
            )
            orphans = cur.fetchone()[0]
            if orphans:
                raise RuntimeError(f"dims.devices has {orphans} orphan player_id rows")

    return {table: len(rows[table]) for table in LOAD_ORDER}


def load_dimensions(
    config: ScenarioConfig,
    *,
    connect: Callable[..., Any] | None = None,
) -> dict[str, int]:
    """Connect to Postgres and refresh dimensions."""

    if connect is None:
        import psycopg

        connect = psycopg.connect

    with connect(**connection_settings()) as conn:
        return refresh_dimensions(conn, config)


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Load generated public dimensions into Postgres dims tables."
    )
    parser.add_argument(
        "--config",
        default=str(DEFAULT_CONFIG),
        help="Scenario YAML used to generate dimensions.",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    _load_dotenv()
    args = _parse_args(argv)
    config_path = Path(args.config)
    config = load_config(config_path)
    counts = load_dimensions(config)
    summary = {
        "config": str(config_path),
        "seed": config.seed,
        "counts": counts,
    }
    print(f"DIM_LOAD_JSON={json.dumps(summary, sort_keys=True)}")
    print(
        "Loaded dims from "
        f"{config_path.name} (seed {config.seed}): "
        + ", ".join(f"{name}={count}" for name, count in counts.items())
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
