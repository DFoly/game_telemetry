"""Schemas, locations and naming rules for dimension snapshots."""

from __future__ import annotations

import hashlib
from collections.abc import Iterable
from dataclasses import dataclass
from types import MappingProxyType

from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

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


def _field(name: str, data_type: object, *, nullable: bool = False) -> StructField:
    return StructField(name, data_type, nullable)


def _row(fields: list[StructField]) -> tuple[tuple[str, object], ...]:
    return tuple((field.name, field.dataType) for field in fields)


_TYPED_FIELDS = {
    "players": [
        _field("player_id", StringType()),
        _field("region", StringType()),
        _field("country", StringType()),
        _field("platform", StringType()),
        _field("account_created_at", TimestampType()),
        _field("birth_year_bucket", StringType()),
        _field("email_hash", StringType()),
        _field("plan", StringType()),
    ],
    "devices": [
        _field("device_id", StringType()),
        _field("player_id", StringType()),
        _field("platform", StringType()),
        _field("operating_system", StringType()),
        _field("client_version", StringType()),
    ],
    "game_modes": [
        _field("game_id", StringType()),
        _field("mode", StringType()),
        _field("max_team_size", IntegerType()),
        _field("ranked", BooleanType()),
    ],
    "servers": [
        _field("server_id", StringType()),
        _field("region", StringType()),
        _field("capacity", IntegerType()),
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
        table: tuple(field.name for field in schema.fields)
        for table, schema in DIMENSION_SCHEMAS.items()
    }
)

RAW_LINEAGE_FIELDS = [
    _field("snapshot_id", StringType()),
    _field("loaded_at", TimestampType()),
    _field("source_table", StringType()),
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
        table: tuple(field.name for field in schema.fields)
        for table, schema in DIMENSION_RAW_SCHEMAS.items()
    }
)
DIMENSION_SILVER_COLUMNS = MappingProxyType(
    {
        table: tuple(field.name for field in schema.fields)
        for table, schema in DIMENSION_SILVER_SCHEMAS.items()
    }
)


def _sql_type(data_type: object) -> str:
    if isinstance(data_type, StringType):
        return "STRING"
    if isinstance(data_type, TimestampType):
        return "TIMESTAMP"
    if isinstance(data_type, IntegerType):
        return "INT"
    if isinstance(data_type, BooleanType):
        return "BOOLEAN"
    raise TypeError(f"unsupported Spark type for DDL: {data_type!r}")


def _ddl(schema: StructType) -> str:
    return ",\n    ".join(
        f"`{field.name}` {_sql_type(field.dataType)}"
        for field in schema.fields
    )


DIMENSION_RAW_DDL = MappingProxyType(
    {table: _ddl(schema) for table, schema in DIMENSION_RAW_SCHEMAS.items()}
)
DIMENSION_SILVER_DDL = MappingProxyType(
    {table: _ddl(schema) for table, schema in DIMENSION_SILVER_SCHEMAS.items()}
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

    ordered = sorted(str(key) for key in keys)
    digest = hashlib.sha256()
    for key in ordered:
        digest.update(key.encode("utf-8"))
        digest.update(b"\n")
    return digest.hexdigest()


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
