"""Shared Spark schemas and the strict parser for generator events."""

from .parser import (
    PARSER_VERSION,
    SUPPORTED_SCHEMA_VERSION,
    ParseFailure,
    ParseReason,
    ParseResult,
    ParseSuccess,
    normalize_raw,
    parse_record,
)
from .schemas import (
    ENVELOPE_FIELDS,
    PAYLOAD_SCHEMAS,
    TOPIC_SCHEMAS,
    schema_for_topic,
)

__all__ = [
    "ENVELOPE_FIELDS",
    "PARSER_VERSION",
    "PAYLOAD_SCHEMAS",
    "SUPPORTED_SCHEMA_VERSION",
    "TOPIC_SCHEMAS",
    "ParseFailure",
    "ParseReason",
    "ParseResult",
    "ParseSuccess",
    "normalize_raw",
    "parse_record",
    "schema_for_topic",
]
