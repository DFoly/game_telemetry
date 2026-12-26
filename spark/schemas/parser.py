"""Strict, exception-free parsing of generator wire records."""

from __future__ import annotations

import json
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from pydantic import ValidationError

from generators.contracts import (
    GAMEPLAY_EVENT_CLASSES,
    MATCH_EVENT_CLASSES,
    PURCHASE_EVENT_CLASSES,
    REPORT_EVENT_CLASSES,
    SESSION_EVENT_CLASSES,
    SERVER_METRICS_EVENT_CLASSES,
    GAMEPLAY_TOPIC,
    MATCH_TOPIC,
    PURCHASES_TOPIC,
    REPORTS_TOPIC,
    SERVER_METRICS_TOPIC,
    SESSION_TOPIC,
    EventEnvelope,
    parse_event,
)

SUPPORTED_SCHEMA_VERSION = 1
PARSER_VERSION = "1"

_EVENT_CLASSES = {
    SESSION_TOPIC: SESSION_EVENT_CLASSES,
    MATCH_TOPIC: MATCH_EVENT_CLASSES,
    GAMEPLAY_TOPIC: GAMEPLAY_EVENT_CLASSES,
    PURCHASES_TOPIC: PURCHASE_EVENT_CLASSES,
    REPORTS_TOPIC: REPORT_EVENT_CLASSES,
    SERVER_METRICS_TOPIC: SERVER_METRICS_EVENT_CLASSES,
}


class ParseReason(StrEnum):
    """Stable categories for records that cannot enter the typed layer."""

    UNKNOWN_TOPIC = "unknown_topic"
    INVALID_JSON = "invalid_json"
    MISSING_FIELD = "missing_field"
    UNEXPECTED_FIELD = "unexpected_field"
    UNKNOWN_EVENT_TYPE = "unknown_event_type"
    UNSUPPORTED_SCHEMA_VERSION = "unsupported_schema_version"
    INVALID_VALUE = "invalid_value"


@dataclass(frozen=True, slots=True)
class ParseSuccess:
    """A validated event in its normalised, schema-shaped representation."""

    row: dict[str, Any]


@dataclass(frozen=True, slots=True)
class ParseFailure:
    """An unmodified input record together with a machine-readable reason."""

    raw: bytes | str
    reason: ParseReason
    message: str
    field: str | None = None


ParseResult = ParseSuccess | ParseFailure


def parse_record(topic: str, raw: bytes | str) -> ParseResult:
    """Validate one Kafka value against the contract for ``topic``.

    The raw value is never modified. Bad input is returned as a failure rather
    than raised so a streaming job can route it to the DLQ without retrying.
    """

    event_classes = _EVENT_CLASSES.get(topic)
    if event_classes is None:
        return _failure(raw, ParseReason.UNKNOWN_TOPIC, f"unknown topic: {topic!r}")

    try:
        decoded = json.loads(raw)
    except (TypeError, ValueError, UnicodeError):
        return _failure(raw, ParseReason.INVALID_JSON, "record is not valid JSON")

    if not isinstance(decoded, dict):
        return _failure(
            raw,
            ParseReason.INVALID_JSON,
            "record must be a JSON object",
        )

    if "event_type" not in decoded:
        return _failure(
            raw,
            ParseReason.MISSING_FIELD,
            "event_type is required",
            "event_type",
        )
    event_type = decoded["event_type"]
    if not isinstance(event_type, str):
        return _failure(
            raw,
            ParseReason.INVALID_VALUE,
            "event_type must be a string",
            "event_type",
        )
    if event_type not in event_classes:
        return _failure(
            raw,
            ParseReason.UNKNOWN_EVENT_TYPE,
            f"unknown event_type for {topic}: {event_type!r}",
            "event_type",
        )

    version = decoded.get("schema_version")
    if type(version) is int and version >= 1 and version != SUPPORTED_SCHEMA_VERSION:
        return _unsupported_version(raw, version)

    try:
        event = parse_event(topic, raw)
    except ValidationError as exc:
        return _validation_failure(raw, exc)
    except ValueError as exc:
        # The JSON shape checks above cover the contract parser's explicit
        # ValueErrors; retain a safe fallback if the contracts add another one.
        return _failure(raw, ParseReason.INVALID_VALUE, str(exc))

    if event.schema_version != SUPPORTED_SCHEMA_VERSION:
        return _unsupported_version(raw, event.schema_version)

    return ParseSuccess(row=_normalise(event))


def _normalise(event: EventEnvelope[Any]) -> dict[str, Any]:
    return event.model_dump(mode="python")


def _unsupported_version(raw: bytes | str, version: int) -> ParseFailure:
    return _failure(
        raw,
        ParseReason.UNSUPPORTED_SCHEMA_VERSION,
        f"schema_version {version} is not supported (expected {SUPPORTED_SCHEMA_VERSION})",
        "schema_version",
    )


def _validation_failure(raw: bytes | str, exc: ValidationError) -> ParseFailure:
    error = exc.errors()[0]
    error_type = error.get("type")
    if error_type == "extra_forbidden":
        reason = ParseReason.UNEXPECTED_FIELD
    elif error_type == "missing":
        reason = ParseReason.MISSING_FIELD
    else:
        reason = ParseReason.INVALID_VALUE

    field = _field_path(error.get("loc", ()))
    return _failure(raw, reason, str(error.get("msg", "validation failed")), field)


def _field_path(loc: tuple[Any, ...]) -> str | None:
    if not loc:
        return None
    return ".".join(str(part) for part in loc)


def _failure(
    raw: bytes | str,
    reason: ParseReason,
    message: str,
    field: str | None = None,
) -> ParseFailure:
    return ParseFailure(raw=raw, reason=reason, message=message, field=field)
