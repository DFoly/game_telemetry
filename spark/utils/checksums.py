"""Canonical sorted-line checksums shared by reconciliation helpers."""

from __future__ import annotations

import hashlib
from collections.abc import Iterable


def sorted_line_checksum(
    values: Iterable[str],
    *,
    encoding: str = "utf-8",
    trailing_newline: bool = False,
) -> str:
    """Hash sorted values as newline-separated text.

    ``trailing_newline`` preserves the historical dimension key checksum format,
    which appends a newline after every key including the last.
    """

    ordered = sorted(str(value) for value in values)
    if not ordered:
        text = ""
    elif trailing_newline:
        text = "".join(f"{value}\n" for value in ordered)
    else:
        text = "\n".join(ordered)
    return hashlib.sha256(text.encode(encoding)).hexdigest()
