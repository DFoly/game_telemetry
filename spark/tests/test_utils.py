"""Focused tests for reusable Spark helpers that do not need a live session."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime

import pytest
from pyspark.sql.types import StringType, StructField, StructType

from spark.utils.checksums import sorted_line_checksum
from spark.utils.delta import DeltaTableSpec, transaction_app_id
from spark.utils.schema import column_names, schema_ddl
from spark.utils.session import DEFAULT_SPARK_CONFIG
from spark.utils.streaming import stop_queries, wait_for_queries
from spark.utils.time import parse_duration_seconds, parse_iso_utc


def test_transaction_identity_varies_by_role_lineage_and_subject() -> None:
    bronze = transaction_app_id("bronze", "lineage-a", "purchases")
    dlq = transaction_app_id("dlq", "lineage-a", "purchases")
    new_lineage = transaction_app_id("bronze", "lineage-b", "purchases")
    other_subject = transaction_app_id("bronze", "lineage-a", "reports")

    assert len({bronze, dlq, new_lineage, other_subject}) == 4
    assert bronze == "bronze:lineage-a:purchases"


def test_table_spec_defaults_to_append_only_but_can_opt_out() -> None:
    schema = StructType([StructField("id", StringType())])

    spec = DeltaTableSpec("path", schema)
    assert spec.append_only
    assert spec.partition_columns == ()
    assert spec.ddl == "`id` STRING"
    assert not DeltaTableSpec("path", schema, append_only=False).append_only
    assert DeltaTableSpec(
        "path",
        schema,
        append_only=False,
        partition_columns=("dt",),
    ).partition_columns == ("dt",)


def test_schema_helpers_render_columns_and_ddl() -> None:
    schema = StructType(
        [
            StructField("id", StringType(), nullable=False),
            StructField("dt", StringType(), nullable=True),
        ]
    )

    assert column_names(schema) == ("id", "dt")
    assert schema_ddl(schema) == "`id` STRING,\n    `dt` STRING"


def test_sorted_line_checksum_preserves_legacy_newline_modes() -> None:
    values = ["b", "a"]
    assert sorted_line_checksum(values) == hashlib.sha256(
        b"a\nb"
    ).hexdigest()
    assert sorted_line_checksum(values, trailing_newline=True) == (
        hashlib.sha256(b"a\nb\n").hexdigest()
    )
    assert sorted_line_checksum([]) == hashlib.sha256(b"").hexdigest()


def test_time_helpers_parse_durations_and_aware_iso_timestamps() -> None:
    assert parse_duration_seconds("2 hours") == 7200
    assert parse_duration_seconds("30m") == 1800
    assert parse_duration_seconds("0.5s") == 0
    assert parse_iso_utc("2026-01-05T18:00:00Z") == datetime(
        2026, 1, 5, 18, 0, tzinfo=UTC
    )
    assert parse_iso_utc("2026-01-05T19:00:00+01:00") == datetime(
        2026, 1, 5, 18, 0, tzinfo=UTC
    )
    with pytest.raises(ValueError):
        parse_iso_utc("2026-01-05T18:00:00")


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
