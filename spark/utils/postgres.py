"""Postgres connection, schema bootstrap, and serving upsert helpers."""

from __future__ import annotations

import os
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

DEFAULT_SERVING_DDL_PATH = (
    Path(__file__).resolve().parents[2]
    / "scripts"
    / "postgres_serving_schema.sql"
)


@dataclass(frozen=True, slots=True)
class PostgresSettings:
    """Connection settings used by the Spark driver in Docker."""

    host: str = "postgres"
    port: int = 5432
    dbname: str = "game"
    user: str = "postgres"
    password: str = "postgres123"

    @classmethod
    def from_env(
        cls,
        *,
        host: str = "postgres",
        port: int = 5432,
        dbname: str | None = None,
        user: str | None = None,
        password: str | None = None,
    ) -> PostgresSettings:
        return cls(
            host=host,
            port=port,
            dbname=dbname or os.environ.get("POSTGRES_DB", "game"),
            user=user or os.environ.get("POSTGRES_USER", "postgres"),
            password=(
                password
                if password is not None
                else os.environ.get("POSTGRES_PASSWORD", "postgres123")
            ),
        )

    def as_kwargs(self) -> dict[str, Any]:
        return {
            "host": self.host,
            "port": self.port,
            "dbname": self.dbname,
            "user": self.user,
            "password": self.password,
        }


def normalize_row_value(value: Any) -> Any:
    """Attach UTC to naive Spark timestamps before Postgres insert."""

    if isinstance(value, datetime) and value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value


def upsert_sql(
    table: str,
    columns: Sequence[str],
    keys: Sequence[str],
    *,
    schema: str = "serving",
    conflict_condition: str | None = None,
) -> str:
    """Build a parameterized Postgres INSERT ... ON CONFLICT upsert."""

    if not columns:
        raise ValueError("columns must not be empty")
    if len(set(columns)) != len(columns):
        raise ValueError("columns must be unique")
    unknown_keys = [key for key in keys if key not in columns]
    if unknown_keys:
        raise ValueError(
            f"primary key columns not in column list: {unknown_keys}"
        )

    quoted_columns = ", ".join(columns)
    placeholders = ", ".join(["%s"] * len(columns))
    conflict_keys = ", ".join(keys)
    updates = [
        f"{column} = EXCLUDED.{column}"
        for column in columns
        if column not in keys
    ]
    statement = (
        f"INSERT INTO {schema}.{table} ({quoted_columns}) "
        f"VALUES ({placeholders}) "
        f"ON CONFLICT ({conflict_keys}) "
    )
    if not updates:
        statement += "DO NOTHING"
    else:
        statement += "DO UPDATE SET " + ", ".join(updates)
        if conflict_condition:
            statement += f" WHERE {conflict_condition}"
    return statement


def apply_schema_sql(
    settings: PostgresSettings,
    ddl_path: Path | str = DEFAULT_SERVING_DDL_PATH,
) -> None:
    """Execute the idempotent serving DDL script in one transaction."""

    import psycopg

    sql = Path(ddl_path).read_text(encoding="utf-8")
    with psycopg.connect(**settings.as_kwargs()) as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(sql)


def upsert_rows(
    settings: PostgresSettings,
    *,
    table: str,
    columns: Sequence[str],
    keys: Sequence[str],
    rows: Iterable[Sequence[Any]],
    schema: str = "serving",
    conflict_condition: str | None = None,
) -> int:
    """Upsert all rows for one table in one transaction."""

    normalized_rows = [
        tuple(normalize_row_value(value) for value in row)
        for row in rows
    ]
    if not normalized_rows:
        return 0

    import psycopg

    statement = upsert_sql(
        table,
        columns,
        keys,
        schema=schema,
        conflict_condition=conflict_condition,
    )
    with psycopg.connect(**settings.as_kwargs()) as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.executemany(statement, normalized_rows)
    return len(normalized_rows)


__all__ = [
    "DEFAULT_SERVING_DDL_PATH",
    "PostgresSettings",
    "apply_schema_sql",
    "normalize_row_value",
    "upsert_rows",
    "upsert_sql",
]
