"""Tests for deterministic Postgres dimension loading."""

from __future__ import annotations

from generators.config import ModeConfig, load_config
from scripts.load_dims_postgres import (
    COLUMNS,
    PRIMARY_KEYS,
    _delete_missing_statement,
    _upsert_statement,
    dimension_rows,
)


def test_dimension_rows_match_scenario_and_hide_truth() -> None:
    config = load_config("generators/scenarios/verify_step5.yaml")
    rows = dimension_rows(config)
    again = dimension_rows(config)

    assert rows == again
    assert rows.counts() == {
        "players": 80,
        "devices": 80,
        "game_modes": 1,
        "servers": 1,
    }
    assert rows.players[0][0] == "p_000001"
    assert rows.devices[0][0] == "p_000001-d1"
    assert rows.game_modes == (("arena", "casual_5v5", 5, False),)
    assert rows.servers == (("smoke-srv-001", "smoke", 100),)

    public_columns = {column for columns in COLUMNS.values() for column in columns}
    assert not public_columns & {
        "true_skill",
        "activity_tier",
        "lifetime_days",
        "cheater_type",
        "cheat_intensity",
    }


def test_game_modes_use_composite_key_for_multiple_modes_same_game() -> None:
    base = load_config("generators/scenarios/verify_step5.yaml")
    config = base.model_copy(
        update={
            "modes": [
                ModeConfig(
                    game_id="arena",
                    mode="casual_5v5",
                    max_team_size=5,
                    ranked=False,
                    weight=1.0,
                ),
                ModeConfig(
                    game_id="arena",
                    mode="ranked_5v5",
                    max_team_size=5,
                    ranked=True,
                    weight=1.0,
                ),
            ]
        }
    )

    rows = dimension_rows(config)

    assert len(rows.game_modes) == 2
    assert {row[0] for row in rows.game_modes} == {"arena"}
    assert [row[1] for row in rows.game_modes] == [
        "casual_5v5",
        "ranked_5v5",
    ]
    assert PRIMARY_KEYS["game_modes"] == ("game_id", "mode")
    statement = _upsert_statement("game_modes")
    assert "ON CONFLICT (game_id, mode) DO UPDATE" in statement
    assert "EXCLUDED.max_team_size" in statement
    assert "EXCLUDED.mode" not in statement  # mode is part of the conflict key


def test_delete_missing_statement_uses_each_primary_key() -> None:
    statement = _delete_missing_statement("game_modes", "_stage_game_modes")

    assert "target.game_id = stage.game_id" in statement
    assert "target.mode = stage.mode" in statement
    assert "dims.game_modes" in statement
