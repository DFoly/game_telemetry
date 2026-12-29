"""Small shared helpers for host-side repository scripts."""

from __future__ import annotations

import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_BOOTSTRAP_SERVERS = "localhost:9094"
DEFAULT_POSTGRES_HOST = "localhost"
DEFAULT_POSTGRES_PORT = 5433
DEFAULT_POSTGRES_USER = "postgres"
DEFAULT_POSTGRES_PASSWORD = "postgres123"
DEFAULT_POSTGRES_DB = "game"


def load_dotenv(path: Path = ROOT / ".env") -> None:
    """Load KEY=VALUE pairs from .env without overriding process env."""

    if not path.exists():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip("\"'"))


def postgres_connection_settings() -> dict[str, str | int]:
    """Return local Postgres connection defaults overridden by environment."""

    return {
        "host": os.environ.get("POSTGRES_HOST", DEFAULT_POSTGRES_HOST),
        "port": int(os.environ.get("POSTGRES_PORT", str(DEFAULT_POSTGRES_PORT))),
        "user": os.environ.get("POSTGRES_USER", DEFAULT_POSTGRES_USER),
        "password": os.environ.get("POSTGRES_PASSWORD", DEFAULT_POSTGRES_PASSWORD),
        "dbname": os.environ.get("POSTGRES_DB", DEFAULT_POSTGRES_DB),
    }
