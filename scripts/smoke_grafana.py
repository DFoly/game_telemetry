#!/usr/bin/env python3
"""Smoke-check the provisioned Grafana serving dashboard."""

from __future__ import annotations

import argparse
import base64
import json
import os
import sys
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.common import load_dotenv  # noqa: E402

DEFAULT_GRAFANA_URL = "http://localhost:3000"
DEFAULT_GRAFANA_USER = "admin"
DEFAULT_GRAFANA_PASSWORD = "admin"
DEFAULT_TIMEOUT_SECONDS = 30.0
DATASOURCE_UID = "game-postgres"
DASHBOARD_UID = "game-telemetry"
DASHBOARD_PATH = ROOT / "grafana" / "dashboards" / "game_telemetry.json"
SERVING_TABLES = (
    "serving.live_ccu_1m",
    "serving.live_matchmaking_1m",
    "serving.server_health_1m",
    "serving.anti_cheat_flags",
    "serving.live_revenue_1m",
)


class GrafanaSmokeError(RuntimeError):
    """Grafana provisioning or connectivity check failed."""


def _authorization(username: str, password: str) -> str:
    token = base64.b64encode(
        f"{username}:{password}".encode("utf-8")
    ).decode("ascii")
    return f"Basic {token}"


def _get_json(
    url: str,
    *,
    username: str,
    password: str,
    timeout: float = 10.0,
) -> dict[str, Any]:
    request = Request(
        url,
        headers={
            "Accept": "application/json",
            "Authorization": _authorization(username, password),
        },
    )
    try:
        with urlopen(request, timeout=timeout) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise GrafanaSmokeError(
            f"GET {url} returned HTTP {exc.code}: {body[:500]}"
        ) from exc
    except (URLError, OSError, ValueError) as exc:
        raise GrafanaSmokeError(f"GET {url} failed: {exc}") from exc
    if not isinstance(payload, dict):
        raise GrafanaSmokeError(f"GET {url} did not return a JSON object")
    return payload


def validate_datasource(
    datasource: Mapping[str, Any], *, expected_database: str
) -> list[str]:
    """Validate the provisioned Postgres datasource response."""

    issues: list[str] = []
    if datasource.get("uid") != DATASOURCE_UID:
        issues.append(
            f"datasource uid {datasource.get('uid')!r} != {DATASOURCE_UID!r}"
        )
    if datasource.get("type") not in {
        "postgres",
        "grafana-postgresql-datasource",
    }:
        issues.append(
            f"datasource type {datasource.get('type')!r} is not Postgres"
        )
    url = str(datasource.get("url", ""))
    if "postgres:5432" not in url:
        issues.append(f"datasource url {url!r} does not target postgres:5432")
    json_data = datasource.get("jsonData")
    database = datasource.get("database")
    if not database and isinstance(json_data, Mapping):
        database = json_data.get("database")
    if database != expected_database:
        issues.append(
            f"datasource database {database!r} != {expected_database!r}"
        )
    return issues


def validate_dashboard(dashboard: Mapping[str, Any]) -> list[str]:
    """Validate the provisioned dashboard structure and serving table use."""

    issues: list[str] = []
    if dashboard.get("uid") != DASHBOARD_UID:
        issues.append(
            f"dashboard uid {dashboard.get('uid')!r} != {DASHBOARD_UID!r}"
        )
    if not dashboard.get("title"):
        issues.append("dashboard title is missing")
    panels = dashboard.get("panels")
    if not isinstance(panels, list) or not panels:
        issues.append("dashboard has no panels")
        return issues

    sql_parts: list[str] = []
    for panel in panels:
        if not isinstance(panel, Mapping):
            issues.append("dashboard contains a non-object panel")
            continue
        targets = panel.get("targets")
        if not isinstance(targets, list) or not targets:
            issues.append(
                f"panel {panel.get('title')!r} has no query targets"
            )
            continue
        for target in targets:
            if not isinstance(target, Mapping):
                continue
            raw_sql = target.get("rawSql")
            if isinstance(raw_sql, str):
                sql_parts.append(raw_sql)

    sql = "\n".join(sql_parts)
    for table in SERVING_TABLES:
        if table not in sql:
            issues.append(f"dashboard queries do not reference {table}")
    if "$__timeFilter" not in sql:
        issues.append("dashboard queries do not use $__timeFilter")
    return issues


def _wait_for_health(
    base_url: str,
    *,
    username: str,
    password: str,
    timeout: float,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    last_error = "no response"
    while True:
        try:
            health = _get_json(
                f"{base_url}/api/health",
                username=username,
                password=password,
            )
            if health.get("database") == "ok":
                return health
            last_error = f"database status is {health.get('database')!r}"
        except GrafanaSmokeError as exc:
            last_error = str(exc)
        if time.monotonic() >= deadline:
            raise GrafanaSmokeError(
                f"Grafana did not become healthy within {timeout:g}s: "
                f"{last_error}"
            )
        time.sleep(1.0)


def _wait_for_json(
    url: str,
    *,
    username: str,
    password: str,
    timeout: float,
    label: str,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    last_error = "no response"
    while True:
        try:
            return _get_json(
                url,
                username=username,
                password=password,
            )
        except GrafanaSmokeError as exc:
            last_error = str(exc)
        if time.monotonic() >= deadline:
            raise GrafanaSmokeError(
                f"{label} did not become available within {timeout:g}s: "
                f"{last_error}"
            )
        time.sleep(1.0)


def run(args: argparse.Namespace) -> None:
    load_dotenv()
    base_url = args.url.rstrip("/")
    username = os.environ.get("GRAFANA_ADMIN_USER", DEFAULT_GRAFANA_USER)
    password = os.environ.get(
        "GRAFANA_ADMIN_PASSWORD", DEFAULT_GRAFANA_PASSWORD
    )
    expected_database = os.environ.get("POSTGRES_DB", "game")

    _wait_for_health(
        base_url,
        username=username,
        password=password,
        timeout=args.timeout,
    )
    print(f"  Grafana healthy at {base_url}", flush=True)

    datasource = _wait_for_json(
        f"{base_url}/api/datasources/uid/{DATASOURCE_UID}",
        username=username,
        password=password,
        timeout=args.timeout,
        label="Postgres datasource",
    )
    issues = validate_datasource(
        datasource, expected_database=expected_database
    )
    if issues:
        raise GrafanaSmokeError(
            "datasource provisioning mismatch: " + "; ".join(issues)
        )

    datasource_health = _get_json(
        f"{base_url}/api/datasources/uid/{DATASOURCE_UID}/health",
        username=username,
        password=password,
    )
    if str(datasource_health.get("status", "")).upper() != "OK":
        raise GrafanaSmokeError(
            "Postgres datasource health check failed: "
            f"{datasource_health.get('message', datasource_health)}"
        )
    print("  Postgres datasource connected", flush=True)

    response = _wait_for_json(
        f"{base_url}/api/dashboards/uid/{DASHBOARD_UID}",
        username=username,
        password=password,
        timeout=args.timeout,
        label="provisioned dashboard",
    )
    dashboard = response.get("dashboard")
    if not isinstance(dashboard, Mapping):
        raise GrafanaSmokeError("dashboard response has no dashboard object")
    issues = validate_dashboard(dashboard)
    if issues:
        raise GrafanaSmokeError(
            "dashboard provisioning mismatch: " + "; ".join(issues)
        )
    panel_count = len(dashboard.get("panels", []))
    print(
        f"  Dashboard {DASHBOARD_UID!r} provisioned with {panel_count} panels",
        flush=True,
    )
    print(
        "PASS: Grafana healthy, Postgres datasource connected, "
        "live dashboard provisioned"
    )


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Smoke-check the provisioned Grafana serving dashboard."
    )
    parser.add_argument(
        "--url",
        default=os.environ.get("GRAFANA_URL", DEFAULT_GRAFANA_URL),
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT_SECONDS,
        help="Seconds to wait for Grafana health.",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        run(args)
    except GrafanaSmokeError as exc:
        print(f"FAIL: {exc}", file=sys.stderr, flush=True)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
