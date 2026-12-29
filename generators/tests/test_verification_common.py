"""Tests for shared script and verification helpers."""

from __future__ import annotations

import os
from types import SimpleNamespace

import pytest

from scripts.common import ROOT, load_dotenv
from scripts.verification_common import (
    VerificationError,
    parse_marker_json,
    require_spark_files,
    spark_job_command,
    stream_env,
)


def test_load_dotenv_sets_only_missing_values(
    tmp_path, monkeypatch
) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        "# comment\n"
        "GT_TEST_NEW='new value'\n"
        "GT_TEST_EXISTING=file\n",
        encoding="utf-8",
    )
    monkeypatch.delenv("GT_TEST_NEW", raising=False)
    monkeypatch.setenv("GT_TEST_EXISTING", "process")

    load_dotenv(env_file)

    assert os.environ["GT_TEST_NEW"] == "new value"
    assert os.environ["GT_TEST_EXISTING"] == "process"


def test_parse_marker_json_returns_last_payload_and_reports_missing() -> None:
    output = (
        "noise\n"
        'RESULT={"a": 1}\n'
        'RESULT={"a": 2}\n'
    )
    assert parse_marker_json(output, marker="RESULT=", label="job") == {"a": 2}

    with pytest.raises(VerificationError, match="produced no summary"):
        parse_marker_json("no marker", marker="RESULT=", label="job")


def test_parse_marker_json_rejects_invalid_json() -> None:
    with pytest.raises(VerificationError, match="invalid job output"):
        parse_marker_json("RESULT={bad", marker="RESULT=", label="job")


def test_stream_env_clears_none_and_sets_overrides(monkeypatch) -> None:
    monkeypatch.setenv("TOPIC", "purchases")
    monkeypatch.setenv("ONCE", "0")
    monkeypatch.setenv("DROP_ME", "stale")

    env = stream_env(once=True, values={"DROP_ME": None, "SET_ME": "value"})

    assert env["TOPIC"] == ""
    assert env["ONCE"] == "1"
    assert "DROP_ME" not in env
    assert env["SET_ME"] == "value"


def test_require_spark_files_checks_each_file_with_a() -> None:
    calls: list[list[str]] = []

    def runner(command, *, check):
        calls.append(list(command))
        assert check is False
        return SimpleNamespace(returncode=1)

    with pytest.raises(VerificationError, match="rebuild it"):
        require_spark_files(
            ("/opt/app/a.py", "/opt/app/b.py"),
            message="rebuild it",
            runner=runner,
        )

    assert calls == [
        [
            "docker",
            "exec",
            "spark-master",
            "test",
            "-f",
            "/opt/app/a.py",
            "-a",
            "-f",
            "/opt/app/b.py",
        ]
    ]


def test_spark_job_command_uses_shared_launcher() -> None:
    assert spark_job_command("/opt/app/job.py", "--once") == [
        "bash",
        str(ROOT / "scripts" / "spark_submit.sh"),
        "/opt/app/job.py",
        "--once",
    ]
