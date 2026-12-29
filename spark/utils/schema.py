"""StructType field helpers and Delta DDL generation."""

from __future__ import annotations

from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


def field(
    name: str, data_type: object, *, nullable: bool = False
) -> StructField:
    """Build a named struct field with an explicit nullability default."""

    return StructField(name, data_type, nullable=nullable)


def column_names(schema: StructType) -> tuple[str, ...]:
    """Return field names in schema order."""

    return tuple(field.name for field in schema.fields)


def sql_type(data_type: object) -> str:
    """Map supported Spark types to Delta SQL type names."""

    if isinstance(data_type, StringType):
        return "STRING"
    if isinstance(data_type, TimestampType):
        return "TIMESTAMP"
    if isinstance(data_type, DateType):
        return "DATE"
    if isinstance(data_type, IntegerType):
        return "INT"
    if isinstance(data_type, LongType):
        return "BIGINT"
    if isinstance(data_type, DoubleType):
        return "DOUBLE"
    if isinstance(data_type, BooleanType):
        return "BOOLEAN"
    if isinstance(data_type, BinaryType):
        return "BINARY"
    if isinstance(data_type, ArrayType):
        return f"ARRAY<{sql_type(data_type.elementType)}>"
    raise TypeError(f"unsupported Spark type for DDL: {data_type!r}")


def schema_ddl(schema: StructType) -> str:
    """Render a StructType as the column list used by CREATE TABLE DDL."""

    return ",\n    ".join(
        f"`{field.name}` {sql_type(field.dataType)}"
        for field in schema.fields
    )


def schema_matches(actual: StructType, expected: StructType) -> bool:
    """Compare Spark schemas by ordered field names and data types."""

    return [
        (field.name, field.dataType.simpleString()) for field in actual.fields
    ] == [
        (field.name, field.dataType.simpleString()) for field in expected.fields
    ]
