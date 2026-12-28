"""Focused tests for reusable Spark helpers that do not need a live session."""

from __future__ import annotations

import pytest
from pyspark.sql.types import StringType, StructField, StructType

from spark.utils.delta import DeltaTableSpec, transaction_app_id
from spark.utils.session import DEFAULT_SPARK_CONFIG
from spark.utils.streaming import stop_queries, wait_for_queries


def test_transaction_identity_varies_by_role_lineage_and_subject() -> None:
    bronze = transaction_app_id("bronze", "lineage-a", "purchases")
    dlq = transaction_app_id("dlq", "lineage-a", "purchases")
    new_lineage = transaction_app_id("bronze", "lineage-b", "purchases")
    other_subject = transaction_app_id("bronze", "lineage-a", "reports")

    assert len({bronze, dlq, new_lineage, other_subject}) == 4
    assert bronze == "bronze:lineage-a:purchases"


def test_table_spec_defaults_to_append_only_but_can_opt_out() -> None:
    schema = StructType([StructField("id", StringType())])

    spec = DeltaTableSpec("path", "`id` STRING", schema)
    assert spec.append_only
    assert spec.partition_columns == ()
    assert not DeltaTableSpec(
        "path", "`id` STRING", schema, append_only=False
    ).append_only
    assert DeltaTableSpec(
        "path",
        "`id` STRING, `dt` DATE",
        schema,
        append_only=False,
        partition_columns=("dt",),
    ).partition_columns == ("dt",)


def test_default_session_configuration_enables_delta_in_utc() -> None:
    assert (
        DEFAULT_SPARK_CONFIG["spark.sql.extensions"]
        == "io.delta.sql.DeltaSparkSessionExtension"
    )
    assert DEFAULT_SPARK_CONFIG["spark.sql.session.timeZone"] == "UTC"


class _Query:
    def __init__(
        self,
        name: str,
        *,
        active: bool = False,
        error: Exception | None = None,
    ) -> None:
        self.name = name
        self._active = active
        self._error = error
        self.stop_calls = 0

    @property
    def isActive(self) -> bool:
        return self._active

    def exception(self) -> Exception | None:
        return self._error

    def stop(self) -> None:
        self.stop_calls += 1
        self._active = False


def test_wait_surfaces_a_query_failure() -> None:
    failed = _Query("failed", error=RuntimeError("boom"))
    running = _Query("running", active=True)

    with pytest.raises(RuntimeError, match="boom"):
        wait_for_queries([failed, running], expect_completion=True)

    stop_queries([failed, running])
    assert failed.stop_calls == 0
    assert running.stop_calls == 1


def test_live_wait_rejects_an_unexpected_stop() -> None:
    stopped = _Query("stopped")
    running = _Query("running", active=True)

    with pytest.raises(RuntimeError, match="stopped"):
        wait_for_queries([stopped, running], expect_completion=False)

    stop_queries([running])
    assert running.stop_calls == 1
