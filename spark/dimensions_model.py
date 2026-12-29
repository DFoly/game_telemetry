"""Schemas, locations and naming rules for dimension snapshots."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from types import MappingProxyType

from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    StringType,
    StructType,
    TimestampType,
)

from spark.utils.checksums import sorted_line_checksum
from spark.utils.schema import column_names, field, schema_ddl

DEFAULT_BRONZE_ROOT = "s3a://bronze"
DEFAULT_SILVER_ROOT = "s3a://silver"
DIMENSION_TABLES = ("players", "devices", "game_modes", "servers")
PRIMARY_KEYS = MappingProxyType(
    {
        "players": ("player_id",),
        "devices": ("device_id",),
        "game_modes": ("game_id", "mode"),
        "servers": ("server_id",),
    }
)
SOURCE_TABLES = MappingProxyType(
    {table: f"dims.{table}" for table in DIMENSION_TABLES}
)


_TYPED_FIELDS = {
    "players": [
        field("player_id", StringType()),
        field("region", StringType()),
        field("country", StringType()),
        field("platform", StringType()),
        field("account_created_at", TimestampType()),
        field("birth_year_bucket", StringType()),
        field("email_hash", StringType()),
        field("plan", StringType()),
    ],
    "devices": [
        field("device_id", StringType()),
        field("player_id", StringType()),
        field("platform", StringType()),
        field("operating_system", StringType()),
        field("client_version", StringType()),
    ],
    "game_modes": [
        field("game_id", StringType()),
        field("mode", StringType()),
        field("max_team_size", IntegerType()),
        field("ranked", BooleanType()),
    ],
    "servers": [
        field("server_id", StringType()),
        field("region", StringType()),
        field("capacity", IntegerType()),
    ],
}

DIMENSION_SCHEMAS = MappingProxyType(
    {
        table: StructType(fields)
        for table, fields in _TYPED_FIELDS.items()
    }
)
DIMENSION_COLUMNS = MappingProxyType(
    {
        table: column_names(schema)
        for table, schema in DIMENSION_SCHEMAS.items()
    }
)

RAW_LINEAGE_FIELDS = [
    field("snapshot_id", StringType()),
    field("loaded_at", TimestampType()),
    field("source_table", StringType()),
]
SILVER_LINEAGE_FIELDS = RAW_LINEAGE_FIELDS[:2]

DIMENSION_RAW_SCHEMAS = MappingProxyType(
    {
        table: StructType([*_TYPED_FIELDS[table], *RAW_LINEAGE_FIELDS])
        for table in DIMENSION_TABLES
    }
)
DIMENSION_SILVER_SCHEMAS = MappingProxyType(
    {
        table: StructType([*_TYPED_FIELDS[table], *SILVER_LINEAGE_FIELDS])
        for table in DIMENSION_TABLES
    }
)
DIMENSION_RAW_COLUMNS = MappingProxyType(
    {
        table: column_names(schema)
        for table, schema in DIMENSION_RAW_SCHEMAS.items()
    }
)
DIMENSION_SILVER_COLUMNS = MappingProxyType(
    {
        table: column_names(schema)
        for table, schema in DIMENSION_SILVER_SCHEMAS.items()
    }
)


DIMENSION_RAW_DDL = MappingProxyType(
    {table: schema_ddl(schema) for table, schema in DIMENSION_RAW_SCHEMAS.items()}
)
DIMENSION_SILVER_DDL = MappingProxyType(
    {table: schema_ddl(schema) for table, schema in DIMENSION_SILVER_SCHEMAS.items()}
)


@dataclass(frozen=True, slots=True)
class DimensionPaths:
    """All Delta locations held for one dimension table."""

    table: str
    raw: str
    current: str


def dimension_paths(
    table: str,
    *,
    bronze_root: str = DEFAULT_BRONZE_ROOT,
    silver_root: str = DEFAULT_SILVER_ROOT,
) -> DimensionPaths:
    if table not in DIMENSION_TABLES:
        raise ValueError(f"unknown dimension table: {table!r}")
    bronze_root = bronze_root.rstrip("/")
    silver_root = silver_root.rstrip("/")
    return DimensionPaths(
        table=table,
        raw=f"{bronze_root}/dim_{table}",
        current=f"{silver_root}/dim_{table}",
    )


def keys_checksum(keys: Iterable[str]) -> str:
    """Stable checksum of a primary-key multiset for reconciliation."""

    return sorted_line_checksum(keys, trailing_newline=True)


def composite_key_checksum(rows: Iterable[tuple[str, ...]]) -> str:
    """Checksum for composite keys encoded with ``|`` separators."""

    formatted = ["|".join(str(part) for part in row) for row in rows]
    return keys_checksum(formatted)


__all__ = [
    "DEFAULT_BRONZE_ROOT",
    "DEFAULT_SILVER_ROOT",
    "DIMENSION_COLUMNS",
    "DIMENSION_RAW_COLUMNS",
    "DIMENSION_RAW_DDL",
    "DIMENSION_RAW_SCHEMAS",
    "DIMENSION_SCHEMAS",
    "DIMENSION_SILVER_COLUMNS",
    "DIMENSION_SILVER_DDL",
    "DIMENSION_SILVER_SCHEMAS",
    "DIMENSION_TABLES",
    "DimensionPaths",
    "PRIMARY_KEYS",
    "RAW_LINEAGE_FIELDS",
    "SILVER_LINEAGE_FIELDS",
    "SOURCE_TABLES",
    "composite_key_checksum",
    "dimension_paths",
    "keys_checksum",
]
