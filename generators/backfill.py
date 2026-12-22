"""Read, validate and replay Hive-partitioned JSONL backfill dumps."""

from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import UTC, date
from pathlib import Path
from typing import Any

from .config import ScenarioConfig
from .contracts import (
    GAMEPLAY_TOPIC,
    MATCH_TOPIC,
    PURCHASES_TOPIC,
    REPORTS_TOPIC,
    SERVER_METRICS_TOPIC,
    SESSION_TOPIC,
    EventEnvelope,
    event_key,
    parse_event,
)
from .dims import generate_dimensions
from .entities import Dimensions
from .sinks import RawSink
from .validation import (
    validate_gameplay_events,
    validate_match_events,
    validate_purchase_events,
    validate_report_events,
    validate_server_capacity,
    validate_server_metrics,
    validate_session_events,
)

TOPICS = (
    SESSION_TOPIC,
    MATCH_TOPIC,
    GAMEPLAY_TOPIC,
    PURCHASES_TOPIC,
    REPORTS_TOPIC,
    SERVER_METRICS_TOPIC,
)
_TOPIC_SET = set(TOPICS)
_DATE_PATTERN = re.compile(r"^dt=(\d{4}-\d{2}-\d{2})$")
_PART_PATTERN = re.compile(r"^part-(.+)\.jsonl$")


@dataclass(frozen=True, slots=True)
class DumpLine:
    """One JSONL line and the Hive partition metadata around it."""

    path: Path
    line_number: int
    topic: str
    partition_date: date
    run_id: str
    raw: bytes
    event: EventEnvelope[Any] | None
    kind: str
    error: str | None = None


@dataclass(frozen=True, slots=True)
class BackfillDump:
    root: Path
    files: int
    lines: tuple[DumpLine, ...]
    errors: tuple[str, ...]

    @property
    def normal_events(self) -> list[EventEnvelope[Any]]:
        return [line.event for line in self.lines if line.event is not None]


@dataclass(frozen=True, slots=True)
class BackfillSummary:
    files: int
    records: int
    by_topic: dict[str, int]
    normal: int
    duplicates: int
    malformed: int
    schema_changed: int
    invalid: int


@dataclass(frozen=True, slots=True)
class ReplaySummary:
    files: int
    replayed: int
    skipped_corrupt: int


def read_backfill_dump(
    root: str | Path,
    config: ScenarioConfig | None = None,
) -> BackfillDump:
    """Read every JSONL line under a Hive-style dump directory.

    Malformed and schema-changed lines are retained so callers can validate or
    count the delivery noise that was written to bronze.
    """

    base = Path(root)
    errors: list[str] = []
    lines: list[DumpLine] = []
    paths = sorted(base.rglob("*.jsonl")) if base.exists() else []
    if not base.exists():
        errors.append(f"dump directory does not exist: {base}")
    elif not paths:
        errors.append(f"dump directory contains no JSONL files: {base}")

    for path in paths:
        layout = _parse_layout(path, base)
        if layout is None:
            errors.append(f"unexpected dump path: {path.relative_to(base)}")
            continue
        topic, partition_date, run_id = layout
        try:
            handle = path.open("rb")
        except OSError as exc:
            errors.append(f"cannot read {path}: {exc}")
            continue
        with handle:
            for line_number, raw in enumerate(handle, start=1):
                raw = raw.rstrip(b"\r\n")
                if not raw:
                    errors.append(f"{path}:{line_number}: empty line")
                    continue
                event, kind, error = _classify_line(topic, raw, config)
                lines.append(
                    DumpLine(
                        path=path,
                        line_number=line_number,
                        topic=topic,
                        partition_date=partition_date,
                        run_id=run_id,
                        raw=raw,
                        event=event,
                        kind=kind,
                        error=error,
                    )
                )
    return BackfillDump(
        root=base,
        files=len(paths),
        lines=tuple(lines),
        errors=tuple(errors),
    )


def backfill_summary(dump: BackfillDump) -> BackfillSummary:
    """Count topics, duplicates and delivery-noise categories in a dump."""

    by_topic = Counter(line.topic for line in dump.lines)
    normal = [line for line in dump.lines if line.kind == "normal"]
    event_ids = Counter(
        line.event.event_id for line in normal if line.event is not None
    )
    duplicates = sum(count - 1 for count in event_ids.values() if count > 1)
    return BackfillSummary(
        files=dump.files,
        records=len(dump.lines),
        by_topic=dict(sorted(by_topic.items())),
        normal=len(normal),
        duplicates=duplicates,
        malformed=sum(1 for line in dump.lines if line.kind == "malformed"),
        schema_changed=sum(
            1 for line in dump.lines if line.kind == "schema_changed"
        ),
        invalid=sum(1 for line in dump.lines if line.kind == "invalid"),
    )


def validate_backfill_dump(
    dump: BackfillDump | str | Path,
    config: ScenarioConfig | None = None,
    dims: Dimensions | None = None,
) -> list[str]:
    """Validate a dump's layout, partitions, noise and cross-topic invariants."""

    if not isinstance(dump, BackfillDump):
        dump = read_backfill_dump(dump, config)
    errors = list(dump.errors)
    if config is not None and dims is None:
        dims = generate_dimensions(config)

    allow_malformed = (
        config is not None and config.delivery.malformed_probability > 0
    )
    allow_schema_change = (
        config is not None and config.delivery.schema_change_probability > 0
    )
    allow_duplicates = (
        config is not None and config.delivery.duplicate_probability > 0
    )

    by_event_id: dict[str, list[DumpLine]] = defaultdict(list)
    for line in dump.lines:
        location = f"{line.path}:{line.line_number}"
        if line.kind == "malformed":
            if not allow_malformed:
                errors.append(f"{location}: unexpected malformed JSON")
            continue
        if line.kind == "schema_changed":
            if not allow_schema_change:
                errors.append(f"{location}: unexpected schema-changed record")
            continue
        if line.kind == "invalid" or line.event is None:
            errors.append(f"{location}: invalid event: {line.error}")
            continue

        event = line.event
        if event.event_time.astimezone(UTC).date() != line.partition_date:
            errors.append(
                f"{location}: event_time does not match partition "
                f"{line.partition_date.isoformat()}"
            )
        if event.ingest_time < event.event_time:
            errors.append(f"{location}: ingested before event_time")
        if config is not None:
            if event.producer_id != config.producer_id:
                errors.append(
                    f"{location}: producer_id {event.producer_id!r} does not match "
                    f"{config.producer_id!r}"
                )
            if event.schema_version != config.schema_version:
                errors.append(
                    f"{location}: schema_version {event.schema_version} does not "
                    f"match {config.schema_version}"
                )
            if event.event_time < config.start_time:
                errors.append(f"{location}: event_time is before the publish window")
            if event.ingest_time >= config.end_time:
                errors.append(f"{location}: ingest_time is after the run window")
        by_event_id[event.event_id].append(line)

    for event_id, group in by_event_id.items():
        if len(group) == 1:
            continue
        first = group[0]
        if not allow_duplicates:
            errors.append(
                f"duplicate event_id emitted: {event_id} "
                f"({len(group)} records)"
            )
            continue
        for duplicate in group[1:]:
            if duplicate.topic != first.topic:
                errors.append(f"duplicate event {event_id} changed topic")
            if duplicate.partition_date != first.partition_date:
                errors.append(f"duplicate event {event_id} changed partition date")
            if duplicate.raw != first.raw:
                errors.append(f"duplicate event {event_id} changed wire value")

    events_by_topic: dict[str, list[EventEnvelope[Any]]] = defaultdict(list)
    for group in by_event_id.values():
        event = group[0].event
        if event is not None:
            events_by_topic[group[0].topic].append(event)

    sessions = events_by_topic.get(SESSION_TOPIC, [])
    matches = events_by_topic.get(MATCH_TOPIC, [])
    gameplay = events_by_topic.get(GAMEPLAY_TOPIC, [])
    purchases = events_by_topic.get(PURCHASES_TOPIC, [])
    reports = events_by_topic.get(REPORTS_TOPIC, [])
    metrics = events_by_topic.get(SERVER_METRICS_TOPIC, [])

    errors.extend(
        validate_session_events(sessions, require_complete=False)
    )
    errors.extend(
        validate_match_events(
            matches,
            dims,
            require_complete=False,
        )
    )
    if dims is not None:
        errors.extend(validate_server_capacity(matches, dims))
    errors.extend(validate_server_metrics(metrics, dims))
    errors.extend(
        validate_gameplay_events(
            gameplay,
            matches,
            dims,
            config=config,
            require_complete=False,
        )
    )
    errors.extend(
        validate_purchase_events(
            purchases,
            sessions,
            dims,
            config=config,
            require_complete=False,
        )
    )
    errors.extend(
        validate_report_events(
            reports,
            matches,
            dims,
            config=config,
            require_complete=False,
        )
    )
    return errors


def replay_backfill_dump(
    dump: BackfillDump | str | Path,
    sink: RawSink,
    config: ScenarioConfig | None = None,
) -> ReplaySummary:
    """Replay parseable dump records with their original key and ingest time.

    Corrupt wire values are skipped because a malformed line has no trustworthy
    key or timestamp; the summary reports how many were skipped.
    """

    if not isinstance(dump, BackfillDump):
        dump = read_backfill_dump(dump, config)
    if dump.errors:
        raise ValueError("; ".join(dump.errors))

    replayed = 0
    skipped = 0
    for line in dump.lines:
        if line.event is None or line.kind != "normal":
            skipped += 1
            continue
        sink.publish_raw(
            topic=line.topic,
            key=event_key(line.topic, line.event),
            value=line.raw,
            timestamp=line.event.ingest_time,
        )
        replayed += 1
    return ReplaySummary(
        files=dump.files,
        replayed=replayed,
        skipped_corrupt=skipped,
    )


def _parse_layout(
    path: Path,
    root: Path,
) -> tuple[str, date, str] | None:
    try:
        relative = path.relative_to(root)
    except ValueError:
        return None
    parts = relative.parts
    if len(parts) != 3:
        return None
    topic_part, date_part, file_part = parts
    if not topic_part.startswith("topic="):
        return None
    topic = topic_part.removeprefix("topic=")
    if topic not in _TOPIC_SET:
        return None
    date_match = _DATE_PATTERN.match(date_part)
    if date_match is None:
        return None
    part_match = _PART_PATTERN.match(file_part)
    if part_match is None:
        return None
    try:
        partition_date = date.fromisoformat(date_match.group(1))
    except ValueError:
        return None
    return topic, partition_date, part_match.group(1)


def _classify_line(
    topic: str,
    raw: bytes,
    config: ScenarioConfig | None,
) -> tuple[EventEnvelope[Any] | None, str, str | None]:
    try:
        event = parse_event(topic, raw)
    except Exception as exc:  # noqa: BLE001 - classification is best-effort
        try:
            data = json.loads(raw)
        except (ValueError, UnicodeDecodeError):
            return None, "malformed", str(exc)
        if (
            config is not None
            and isinstance(data, dict)
            and data.get("schema_version") != config.schema_version
        ):
            return None, "schema_changed", str(exc)
        return None, "invalid", str(exc)
    if config is not None and event.schema_version != config.schema_version:
        return event, "schema_changed", "schema_version differs from config"
    return event, "normal", None
