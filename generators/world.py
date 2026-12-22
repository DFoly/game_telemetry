"""Mutable simulation world shared by the session, match and server handlers."""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import TYPE_CHECKING, Any

from .clock import Callback, Scheduler, SimulationClock
from .config import ScenarioConfig
from .contracts import (
    GAMEPLAY_EVENT_CLASSES,
    GAMEPLAY_TOPIC,
    MATCH_EVENT_CLASSES,
    MATCH_TOPIC,
    PURCHASE_EVENT_CLASSES,
    PURCHASES_TOPIC,
    REPORT_EVENT_CLASSES,
    REPORTS_TOPIC,
    SERVER_METRICS_EVENT_CLASSES,
    SERVER_METRICS_TOPIC,
    SESSION_EVENT_CLASSES,
    SESSION_TOPIC,
    EventEnvelope,
    event_id_for,
    serialize_event,
)
from .entities import Dimensions
from .noise import DeliveryPolicy
from .sinks import Record, Sink

if TYPE_CHECKING:
    from .matchmaking import MatchRuntime, QueueEntry
    from .servers import ServerRuntime


@dataclass(slots=True)
class ActiveSession:
    session_id: str
    player_id: str
    device_id: str
    platform: str
    client_version: str
    ip_region: str
    start_time: datetime
    planned_end: datetime
    heartbeat_seq: int = 0
    status: str = "idle"
    queue_ticket_id: str | None = None
    current_match_id: str | None = None
    logout_pending: bool = False
    queue_attempts: int = 0


@dataclass(slots=True)
class World:
    config: ScenarioConfig
    dims: Dimensions
    scheduler: Scheduler
    clock: SimulationClock
    sink: Sink
    delivery: DeliveryPolicy
    run_end: datetime
    busy_until: dict[str, datetime] = field(default_factory=dict)
    active_sessions: dict[str, ActiveSession] = field(default_factory=dict)
    queues: dict[tuple[str, str], dict[str, QueueEntry]] = field(default_factory=dict)
    queue_tickets: dict[str, QueueEntry] = field(default_factory=dict)
    queue_ticking: set[tuple[str, str]] = field(default_factory=set)
    matches: dict[str, MatchRuntime] = field(default_factory=dict)
    server_state: dict[str, ServerRuntime] = field(default_factory=dict)
    events_emitted: int = 0
    events_suppressed: int = 0
    events_duplicated: int = 0
    events_corrupted: int = 0
    events_late: int = 0

    @property
    def now(self) -> datetime:
        return self.clock.now

    @property
    def publish_start(self) -> datetime:
        return self.config.start_time

    def schedule(self, at: datetime, callback: Callback) -> None:
        self.scheduler.schedule(at, callback)

    def emit_event(
        self,
        *,
        topic: str,
        event_type: str,
        event_class: type[EventEnvelope[Any]],
        key: str,
        natural_key: str,
        event_time: datetime,
        payload: object,
    ) -> None:
        """Stamp an event and schedule publication at its simulated ingest time.

        Events that originally happened before the publishing window are warm-up
        state and are not emitted. Events whose ingest time falls after the run
        window are outside this dump and are skipped as well.
        """

        if event_time < self.publish_start:
            self.events_suppressed += 1
            return

        event_id = event_id_for(self.config.producer_id, topic, natural_key)
        ingest_time = self.delivery.ingest_time(event_id, event_time)
        if ingest_time >= self.run_end:
            self.events_suppressed += 1
            return

        event = event_class(
            event_id=event_id,
            event_type=event_type,
            event_time=event_time.astimezone(UTC),
            ingest_time=ingest_time,
            schema_version=self.config.schema_version,
            producer_id=self.config.producer_id,
            payload=payload,
        )
        raw = serialize_event(event)
        value, noise_kind = self.delivery.corrupt(event_id, raw)
        record = Record(
            topic=topic,
            key=key,
            event=event,
            value=value,
            noise_kind=noise_kind,
        )
        self.scheduler.schedule(ingest_time, partial(self.sink.publish, record))
        self.events_emitted += 1
        if value is not None:
            self.events_corrupted += 1
        if self.delivery.late_flush_delay_ms(event_id) > 0:
            self.events_late += 1

        duplicate_delay_ms = self.delivery.duplicate_delay_ms(event_id)
        if duplicate_delay_ms is not None:
            duplicate_at = ingest_time + timedelta(milliseconds=duplicate_delay_ms)
            if duplicate_at < self.run_end:
                duplicate_record = replace(record, duplicate=True)
                self.scheduler.schedule(
                    duplicate_at, partial(self.sink.publish, duplicate_record)
                )
                self.events_duplicated += 1

    def emit_session_event(
        self,
        *,
        event_type: str,
        natural_key: str,
        event_time: datetime,
        payload: object,
    ) -> None:
        player_id = getattr(payload, "player_id")
        self.emit_event(
            topic=SESSION_TOPIC,
            event_type=event_type,
            event_class=SESSION_EVENT_CLASSES[event_type],
            key=player_id,
            natural_key=natural_key,
            event_time=event_time,
            payload=payload,
        )

    def emit_match_event(
        self,
        *,
        event_type: str,
        natural_key: str,
        event_time: datetime,
        payload: object,
    ) -> None:
        player_id = getattr(payload, "player_id")
        self.emit_event(
            topic=MATCH_TOPIC,
            event_type=event_type,
            event_class=MATCH_EVENT_CLASSES[event_type],
            key=player_id,
            natural_key=natural_key,
            event_time=event_time,
            payload=payload,
        )

    def emit_server_metrics_event(
        self,
        *,
        natural_key: str,
        event_time: datetime,
        payload: object,
    ) -> None:
        server_id = getattr(payload, "server_id")
        self.emit_event(
            topic=SERVER_METRICS_TOPIC,
            event_type="snapshot",
            event_class=SERVER_METRICS_EVENT_CLASSES["snapshot"],
            key=server_id,
            natural_key=natural_key,
            event_time=event_time,
            payload=payload,
        )

    def emit_gameplay_event(
        self,
        *,
        event_type: str,
        natural_key: str,
        event_time: datetime,
        payload: object,
    ) -> None:
        player_id = getattr(payload, "player_id")
        self.emit_event(
            topic=GAMEPLAY_TOPIC,
            event_type=event_type,
            event_class=GAMEPLAY_EVENT_CLASSES[event_type],
            key=player_id,
            natural_key=natural_key,
            event_time=event_time,
            payload=payload,
        )

    def emit_purchase_event(
        self,
        *,
        event_type: str,
        natural_key: str,
        event_time: datetime,
        payload: object,
    ) -> None:
        player_id = getattr(payload, "player_id")
        self.emit_event(
            topic=PURCHASES_TOPIC,
            event_type=event_type,
            event_class=PURCHASE_EVENT_CLASSES[event_type],
            key=player_id,
            natural_key=natural_key,
            event_time=event_time,
            payload=payload,
        )

    def emit_report_event(
        self,
        *,
        natural_key: str,
        event_time: datetime,
        payload: object,
    ) -> None:
        reporter_id = getattr(payload, "reporter_id")
        self.emit_event(
            topic=REPORTS_TOPIC,
            event_type="player_report",
            event_class=REPORT_EVENT_CLASSES["player_report"],
            key=reporter_id,
            natural_key=natural_key,
            event_time=event_time,
            payload=payload,
        )
