"""Contract tests for dimension snapshot schemas and locations."""

from __future__ import annotations

from pyspark.sql.types import BooleanType, IntegerType, StringType, TimestampType

from spark.dimensions_model import (
    DIMENSION_COLUMNS,
    DIMENSION_RAW_COLUMNS,
    DIMENSION_RAW_DDL,
    DIMENSION_RAW_SCHEMAS,
    DIMENSION_SCHEMAS,
    DIMENSION_SILVER_COLUMNS,
    DIMENSION_SILVER_DDL,
    DIMENSION_SILVER_SCHEMAS,
    DIMENSION_TABLES,
    PRIMARY_KEYS,
    SOURCE_TABLES,
    composite_key_checksum,
    dimension_paths,
    keys_checksum,
)


def test_dimension_paths_are_distinct_and_named() -> None:
    paths = [dimension_paths(table) for table in DIMENSION_TABLES]
    locations = [location for path in paths for location in (path.raw, path.current)]

    assert len(locations) == len(set(locations))
    for table, path in zip(DIMENSION_TABLES, paths, strict=True):
        assert path.table == table
        assert path.raw == f"s3a://bronze/dim_{table}"
        assert path.current == f"s3a://silver/dim_{table}"
        assert SOURCE_TABLES[table] == f"dims.{table}"


def test_dimension_schemas_are_typed_and_exclude_hidden_truth() -> None:
    assert DIMENSION_TABLES == ("players", "devices", "game_modes", "servers")
    assert PRIMARY_KEYS["game_modes"] == ("game_id", "mode")

    forbidden = {
        "true_skill",
        "activity_tier",
        "lifetime_days",
        "cheater_type",
        "cheat_intensity",
    }
    all_columns = {
        name
        for columns in DIMENSION_RAW_COLUMNS.values()
        for name in columns
    }
    assert not all_columns & forbidden

    assert isinstance(DIMENSION_SCHEMAS["players"]["account_created_at"].dataType, TimestampType)
    assert isinstance(DIMENSION_SCHEMAS["game_modes"]["ranked"].dataType, BooleanType)
    assert isinstance(DIMENSION_SCHEMAS["game_modes"]["max_team_size"].dataType, IntegerType)
    assert isinstance(DIMENSION_SCHEMAS["servers"]["capacity"].dataType, IntegerType)
    assert isinstance(DIMENSION_SCHEMAS["players"]["player_id"].dataType, StringType)

    for table in DIMENSION_TABLES:
        assert tuple(field.name for field in DIMENSION_SCHEMAS[table].fields) == (
            DIMENSION_COLUMNS[table]
        )
        assert DIMENSION_RAW_COLUMNS[table] == (
            DIMENSION_COLUMNS[table]
            + ("snapshot_id", "loaded_at", "source_table")
        )
        assert DIMENSION_SILVER_COLUMNS[table] == (
            DIMENSION_COLUMNS[table] + ("snapshot_id", "loaded_at")
        )
        assert tuple(field.name for field in DIMENSION_RAW_SCHEMAS[table].fields) == (
            DIMENSION_RAW_COLUMNS[table]
        )
        assert tuple(field.name for field in DIMENSION_SILVER_SCHEMAS[table].fields) == (
            DIMENSION_SILVER_COLUMNS[table]
        )
        assert f"`{PRIMARY_KEYS[table][0]}` STRING" in DIMENSION_RAW_DDL[table]
        assert f"`{PRIMARY_KEYS[table][0]}` STRING" in DIMENSION_SILVER_DDL[table]
        assert "`snapshot_id` STRING" in DIMENSION_RAW_DDL[table]
        assert "`source_table` STRING" in DIMENSION_RAW_DDL[table]


def test_key_checksums_are_order_independent_and_composite_aware() -> None:
    assert keys_checksum(["b", "a", "c"]) == keys_checksum(["c", "a", "b"])
    assert keys_checksum(["a"]) != keys_checksum(["a", "b"])
    assert composite_key_checksum([("arena", "ranked"), ("arena", "casual")]) == (
        composite_key_checksum([("arena", "casual"), ("arena", "ranked")])
    )
