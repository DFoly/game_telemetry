"""Tests for Grafana provisioning files and smoke-check helpers."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import yaml

from scripts import smoke_grafana

ROOT = Path(__file__).resolve().parents[2]
DATASOURCE_PATH = (
    ROOT / "grafana" / "provisioning" / "datasources" / "postgres.yml"
)
DASHBOARD_PROVIDER_PATH = (
    ROOT / "grafana" / "provisioning" / "dashboards" / "dashboards.yml"
)
DASHBOARD_PATH = ROOT / "grafana" / "dashboards" / "game_telemetry.json"


def _load_dashboard() -> dict[str, Any]:
    return json.loads(DASHBOARD_PATH.read_text(encoding="utf-8"))


def test_dashboard_json_covers_all_serving_tables() -> None:
    dashboard = _load_dashboard()

    assert smoke_grafana.validate_dashboard(dashboard) == []
    serialized = json.dumps(dashboard)
    for table in smoke_grafana.SERVING_TABLES:
        assert table in serialized
    assert dashboard["refresh"] == "10s"
    assert dashboard["timezone"] == "utc"


def test_dashboard_validation_detects_missing_table_and_uid() -> None:
    dashboard = _load_dashboard()
    dashboard["uid"] = "wrong"
    for panel in dashboard["panels"]:
        for target in panel.get("targets", []):
            if "live_revenue_1m" in target.get("rawSql", ""):
                target["rawSql"] = "SELECT 1"

    issues = smoke_grafana.validate_dashboard(dashboard)
    assert any("dashboard uid" in issue for issue in issues)
    assert any(
        "serving.live_revenue_1m" in issue for issue in issues
    )


def test_datasource_validation_checks_type_url_and_database() -> None:
    datasource = {
        "uid": smoke_grafana.DATASOURCE_UID,
        "type": "postgres",
        "url": "postgres:5432",
        "jsonData": {"database": "game"},
    }
    assert (
        smoke_grafana.validate_datasource(
            datasource, expected_database="game"
        )
        == []
    )

    datasource.update(type="mysql", url="localhost:3306")
    datasource["jsonData"] = {"database": "other"}
    issues = smoke_grafana.validate_datasource(
        datasource, expected_database="game"
    )
    assert len(issues) == 3


def test_grafana_provisioning_files_use_env_credentials() -> None:
    datasource_config = yaml.safe_load(
        DATASOURCE_PATH.read_text(encoding="utf-8")
    )
    datasource = datasource_config["datasources"][0]
    assert datasource["uid"] == smoke_grafana.DATASOURCE_UID
    assert datasource["type"] == "postgres"
    assert datasource["url"] == "postgres:5432"
    assert datasource["user"] == "${POSTGRES_USER}"
    assert datasource["jsonData"]["database"] == "${POSTGRES_DB}"
    assert (
        datasource["secureJsonData"]["password"]
        == "${POSTGRES_PASSWORD}"
    )

    provider_config = yaml.safe_load(
        DASHBOARD_PROVIDER_PATH.read_text(encoding="utf-8")
    )
    provider = provider_config["providers"][0]
    assert provider["options"]["path"] == "/var/lib/grafana/dashboards"
    assert provider["allowUiUpdates"] is False
