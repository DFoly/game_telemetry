"""SparkSession construction shared by streaming and batch jobs."""

from __future__ import annotations

import sys
from collections.abc import Mapping
from types import MappingProxyType

from pyspark.sql import SparkSession

DEFAULT_SPARK_CONFIG = MappingProxyType(
    {
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": (
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        ),
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.streaming.schemaInference": "false",
    }
)


def build_spark_session(
    app_name: str,
    *,
    extra_config: Mapping[str, str] | None = None,
) -> SparkSession:
    """Build a Delta-enabled session with consistent driver/worker settings."""

    builder = SparkSession.builder.appName(app_name)
    for key, value in DEFAULT_SPARK_CONFIG.items():
        builder = builder.config(key, value)
    builder = builder.config("spark.pyspark.python", sys.executable).config(
        "spark.executorEnv.PYSPARK_PYTHON", sys.executable
    )
    for key, value in (extra_config or {}).items():
        builder = builder.config(key, value)
    return builder.getOrCreate()
