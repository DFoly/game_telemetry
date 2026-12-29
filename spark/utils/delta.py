"""Delta table setup and idempotent append helpers."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType

from spark.utils.schema import schema_ddl


@dataclass(frozen=True, slots=True)
class DeltaTableSpec:
    """The physical contract for a Delta table managed by a job."""

    path: str
    schema: StructType
    append_only: bool = True
    partition_columns: tuple[str, ...] = ()

    @property
    def ddl(self) -> str:
        """Render the column DDL directly from the enforced schema."""

        return schema_ddl(self.schema)


def transaction_app_id(role: str, stream_id: str, subject: str) -> str:
    """Build an application ID scoped to one table role and stream lineage."""

    return f"{role}:{stream_id}:{subject}"


def delta_identifier(path: str) -> str:
    """Quote a Delta path for use in Spark SQL statements."""

    return f"delta.`{path.replace('`', '``')}`"


def read_delta(spark: SparkSession, path: str) -> DataFrame:
    """Read a Delta table by path."""

    return spark.read.format("delta").load(path)


def ensure_delta_table(spark: SparkSession, table: DeltaTableSpec) -> None:
    """Create the table if needed, enforce its properties, and check its schema."""

    schema_names = {field.name for field in table.schema.fields}
    unknown_partitions = set(table.partition_columns) - schema_names
    if unknown_partitions:
        raise ValueError(
            "partition columns are not in the table schema: "
            f"{sorted(unknown_partitions)}"
        )

    identifier = delta_identifier(table.path)
    partition_clause = ""
    if table.partition_columns:
        names = ", ".join(f"`{name}`" for name in table.partition_columns)
        partition_clause = f" PARTITIONED BY ({names})"
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {identifier} ({table.ddl}) "
        f"USING DELTA{partition_clause}"
    )
    if table.append_only:
        spark.sql(
            f"ALTER TABLE {identifier} "
            "SET TBLPROPERTIES ('delta.appendOnly' = 'true')"
        )

    actual_schema = read_delta(spark, table.path).schema
    expected = [(field.name, field.dataType) for field in table.schema]
    actual = [(field.name, field.dataType) for field in actual_schema]
    if actual != expected:
        raise RuntimeError(
            f"existing Delta table {table.path} does not match the job schema"
        )


def append_idempotent(
    frame: DataFrame,
    path: str,
    *,
    app_id: str,
    batch_id: int,
) -> None:
    """Append one batch once, even when Spark retries the same batch ID."""

    (
        frame.write.format("delta")
        .mode("append")
        .option("txnAppId", app_id)
        .option("txnVersion", str(batch_id))
        .save(path)
    )
