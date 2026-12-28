"""Pure tests for Step 6 dimension verification helpers."""

from __future__ import annotations

from generators.config import load_config
from scripts import verify_dims as verify


def _result(expected_counts, expected_checksums, *, raw_counts=None):
    dimensions = {}
    for table in verify.TABLE_ORDER:
        want = expected_counts[table]
        dimensions[table] = {
            "raw_count": (raw_counts or expected_counts)[table],
            "raw_snapshot_count": want,
            "raw_snapshot_distinct_keys": want,
            "raw_schema_ok": True,
            "silver_count": want,
            "silver_distinct_keys": want,
            "silver_key_checksum": expected_checksums[table],
            "silver_null_keys": 0,
            "silver_duplicate_keys": 0,
            "silver_schema_ok": True,
            "silver_columns": [],
        }
    return {
        "dimensions": dimensions,
        "enrichment": {
            "purchases": {
                "present": True,
                "rows": 2,
                "enriched_rows": 2,
                "unmatched_player_ids": 0,
                "sample": [],
            }
        },
    }


def test_expected_state_matches_deterministic_fixture() -> None:
    config = load_config("generators/scenarios/verify_step5.yaml")
    counts, checksums, _rows = verify.expected_dimension_state(config)
    again_counts, again_checksums, _ = verify.expected_dimension_state(config)

    assert counts == again_counts
    assert checksums == again_checksums
    assert counts == {
        "players": 80,
        "devices": 80,
        "game_modes": 1,
        "servers": 1,
    }
    assert all(len(checksum) == 64 for checksum in checksums.values())


def test_compare_accepts_matching_reconciliation_and_rerun_growth() -> None:
    config = load_config("generators/scenarios/verify_step5.yaml")
    counts, checksums, _ = verify.expected_dimension_state(config)

    first = verify.compare_dimension_reconciliation(
        _result(counts, checksums),
        expected_counts=counts,
        expected_checksums=checksums,
    )
    assert first == []

    doubled_raw = {table: count * 2 for table, count in counts.items()}
    second = verify.compare_dimension_reconciliation(
        _result(counts, checksums, raw_counts=doubled_raw),
        expected_counts=counts,
        expected_checksums=checksums,
        previous_raw_counts=counts,
    )
    assert second == []


def test_compare_reports_count_checksum_and_join_errors() -> None:
    config = load_config("generators/scenarios/verify_step5.yaml")
    counts, checksums, _ = verify.expected_dimension_state(config)
    result = _result(counts, checksums)
    result["dimensions"]["players"]["silver_count"] += 1
    result["dimensions"]["servers"]["silver_key_checksum"] = "bad"
    result["enrichment"]["purchases"]["enriched_rows"] = 3
    result["enrichment"]["purchases"]["unmatched_player_ids"] = 1

    errors = verify.compare_dimension_reconciliation(
        result,
        expected_counts=counts,
        expected_checksums=checksums,
    )

    joined = "\n".join(errors)
    assert "silver dim_players: count" in joined
    assert "silver dim_servers: key checksum bad" in joined
    assert "purchases: dimension join changed row count 2 -> 3" in joined
    assert "purchases: unmatched_player_ids = 1" in joined
