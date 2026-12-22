"""Event sinks: local JSONL files, Kafka, and an in-memory sink for checks."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

from .contracts import EventEnvelope, serialize_event


@dataclass(frozen=True, slots=True)
class Record:
    topic: str
    key: str
    event: EventEnvelope[Any]
    value: bytes | None = None
    noise_kind: str = "normal"
    duplicate: bool = False

    @property
    def wire_value(self) -> bytes:
        return self.value if self.value is not None else serialize_event(self.event)


class Sink(Protocol):
    def publish(self, record: Record) -> None: ...

    def close(self) -> None: ...


class RawSink(Protocol):
    """A sink that can replay an already-serialised Kafka record."""

    def publish_raw(
        self,
        *,
        topic: str,
        key: str | None,
        value: bytes,
        timestamp: datetime,
    ) -> None: ...

    def close(self) -> None: ...


class MemorySink:
    """Collect records in memory. Useful for tests and validation runs."""

    def __init__(self) -> None:
        self.records: list[Record] = []
        self.closed = False

    @property
    def published(self) -> int:
        return len(self.records)

    def publish(self, record: Record) -> None:
        if self.closed:
            raise RuntimeError("sink is closed")
        self.records.append(record)

    def close(self) -> None:
        self.closed = True


class FileSink:
    """Append canonical event JSON to Hive-style topic/date partitions.

    Layout: ``base_dir/topic=<topic>/dt=<event UTC date>/part-<run_id>.jsonl``.
    Files are appended so a rerun of the same run ID does not silently erase data;
    use a fresh output directory for a clean experiment.
    """

    def __init__(self, base_dir: str | Path, run_id: str = "run") -> None:
        self.base_dir = Path(base_dir)
        self.run_id = re.sub(r"[^A-Za-z0-9._-]+", "_", run_id).strip("._") or "run"
        self._handles: dict[Path, Any] = {}
        self._published = 0
        self._closed = False

    @property
    def published(self) -> int:
        return self._published

    @property
    def closed(self) -> bool:
        return self._closed

    def _path_for(self, record: Record) -> Path:
        event_date = record.event.event_time.astimezone(UTC).strftime("%Y-%m-%d")
        return self.base_dir / f"topic={record.topic}" / f"dt={event_date}" / f"part-{self.run_id}.jsonl"

    def publish(self, record: Record) -> None:
        if self._closed:
            raise RuntimeError("sink is closed")
        path = self._path_for(record)
        handle = self._handles.get(path)
        if handle is None:
            path.parent.mkdir(parents=True, exist_ok=True)
            handle = path.open("ab")
            self._handles[path] = handle
        handle.write(record.wire_value)
        handle.write(b"\n")
        self._published += 1

    def close(self) -> None:
        if self._closed:
            return
        for handle in self._handles.values():
            handle.close()
        self._handles.clear()
        self._closed = True


class KafkaSink:
    """Publish events with the canonical topic, key and JSON value."""

    def __init__(
        self,
        bootstrap_servers: str,
        *,
        client_id: str = "game-telemetry-generator",
        topic_prefix: str = "",
    ) -> None:
        from confluent_kafka import Producer

        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "client.id": client_id,
                "enable.idempotence": True,
                "acks": "all",
                "linger.ms": 5,
            }
        )
        self.topic_prefix = topic_prefix
        self._delivered = 0
        self._errors: list[Any] = []
        self._closed = False

    @property
    def delivered(self) -> int:
        return self._delivered

    @property
    def closed(self) -> bool:
        return self._closed

    def _on_delivery(self, error: Any, _message: Any) -> None:
        if error is not None:
            self._errors.append(error)
        else:
            self._delivered += 1

    def publish(self, record: Record) -> None:
        self.publish_raw(
            topic=record.topic,
            key=record.key,
            value=record.wire_value,
            timestamp=record.event.ingest_time,
        )

    def publish_raw(
        self,
        *,
        topic: str,
        key: str | None,
        value: bytes,
        timestamp: datetime,
    ) -> None:
        if self._closed:
            raise RuntimeError("sink is closed")
        options: dict[str, Any] = {
            "value": value,
            "timestamp": int(timestamp.timestamp() * 1000),
            "on_delivery": self._on_delivery,
        }
        if key is not None:
            options["key"] = key.encode("utf-8")
        topic_name = self.topic_prefix + topic
        try:
            self._producer.produce(topic_name, **options)
        except BufferError:
            # Local queue filled up: serve callbacks and retry once.
            self._producer.poll(0.5)
            self._producer.produce(topic_name, **options)
        self._producer.poll(0)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        remaining = self._producer.flush(30)
        if remaining:
            raise RuntimeError(f"Kafka producer still has {remaining} undelivered messages")
        if self._errors:
            raise RuntimeError(f"Kafka delivery failed: {self._errors[0]}")
