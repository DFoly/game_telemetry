"""Versioned event contracts and deterministic identifiers."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from typing import Any, Generic, Literal, TypeVar

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

EVENT_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "https://game-telemetry.invalid/generator")
SESSION_TOPIC = "session_events"
MATCH_TOPIC = "match_events"
GAMEPLAY_TOPIC = "gameplay_events"
PURCHASES_TOPIC = "purchases"
REPORTS_TOPIC = "reports"
SERVER_METRICS_TOPIC = "server_metrics"
SOURCE_TOPICS: tuple[str, ...] = (
    SESSION_TOPIC,
    MATCH_TOPIC,
    GAMEPLAY_TOPIC,
    PURCHASES_TOPIC,
    REPORTS_TOPIC,
    SERVER_METRICS_TOPIC,
)


def stable_uuid(kind: str, *parts: object) -> str:
    """A UUID derived only from a kind and stable identity parts."""

    name = json.dumps([kind, *[str(part) for part in parts]], separators=(",", ":"))
    return str(uuid.uuid5(EVENT_NAMESPACE, name))


def event_id_for(producer_id: str, topic: str, natural_key: str) -> str:
    """Deterministic event ID. Retries and duplicates reuse this ID."""

    return stable_uuid("event", producer_id, topic, natural_key)


PayloadT = TypeVar("PayloadT", bound=BaseModel)


class EventEnvelope(BaseModel, Generic[PayloadT]):
    """Fields shared by every topic value."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    event_id: str = Field(min_length=1)
    event_type: str = Field(min_length=1)
    event_time: datetime
    ingest_time: datetime
    schema_version: int = Field(ge=1)
    producer_id: str = Field(min_length=1)
    payload: PayloadT

    @field_validator("event_time", "ingest_time")
    @classmethod
    def aware_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamps must be timezone-aware")
        return value.astimezone(UTC)


class SessionCommon(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    player_id: str = Field(min_length=1)
    session_id: str = Field(min_length=1)
    device_id: str = Field(min_length=1)
    platform: str = Field(min_length=1)
    client_version: str = Field(min_length=1)
    ip_region: str = Field(min_length=1)


class SessionLoginPayload(SessionCommon):
    pass


class SessionHeartbeatPayload(SessionCommon):
    heartbeat_seq: int = Field(ge=1)


class SessionLogoutPayload(SessionCommon):
    reason: str = Field(min_length=1)
    session_duration_ms: int = Field(ge=0)


class SessionLoginEvent(EventEnvelope[SessionLoginPayload]):
    event_type: Literal["login"]
    payload: SessionLoginPayload


class SessionHeartbeatEvent(EventEnvelope[SessionHeartbeatPayload]):
    event_type: Literal["heartbeat"]
    payload: SessionHeartbeatPayload


class SessionLogoutEvent(EventEnvelope[SessionLogoutPayload]):
    event_type: Literal["logout"]
    payload: SessionLogoutPayload


SessionEvent = SessionLoginEvent | SessionHeartbeatEvent | SessionLogoutEvent

SESSION_EVENT_CLASSES: dict[str, type[SessionLoginEvent] | type[SessionHeartbeatEvent] | type[SessionLogoutEvent]] = {
    "login": SessionLoginEvent,
    "heartbeat": SessionHeartbeatEvent,
    "logout": SessionLogoutEvent,
}


class MatchCommon(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    player_id: str = Field(min_length=1)
    session_id: str = Field(min_length=1)
    game_id: str = Field(min_length=1)
    mode: str = Field(min_length=1)
    region: str = Field(min_length=1)
    ranked: bool


class QueueJoinedPayload(MatchCommon):
    queue_ticket_id: str = Field(min_length=1)


class MatchFoundPayload(MatchCommon):
    queue_ticket_id: str = Field(min_length=1)
    match_id: str = Field(min_length=1)
    queue_time_ms: int = Field(ge=0)
    server_id: str = Field(min_length=1)


class MatchStartedPayload(MatchCommon):
    match_id: str = Field(min_length=1)
    team_id: str = Field(min_length=1)
    server_id: str = Field(min_length=1)


class MatchEndedPayload(MatchCommon):
    match_id: str = Field(min_length=1)
    team_id: str = Field(min_length=1)
    server_id: str = Field(min_length=1)
    duration_ms: int = Field(ge=0)
    won: bool


class MatchQueueJoinedEvent(EventEnvelope[QueueJoinedPayload]):
    event_type: Literal["queue_joined"]
    payload: QueueJoinedPayload


class MatchFoundEvent(EventEnvelope[MatchFoundPayload]):
    event_type: Literal["match_found"]
    payload: MatchFoundPayload


class MatchStartedEvent(EventEnvelope[MatchStartedPayload]):
    event_type: Literal["match_started"]
    payload: MatchStartedPayload


class MatchEndedEvent(EventEnvelope[MatchEndedPayload]):
    event_type: Literal["match_ended"]
    payload: MatchEndedPayload


MatchEvent = MatchQueueJoinedEvent | MatchFoundEvent | MatchStartedEvent | MatchEndedEvent

MATCH_EVENT_CLASSES: dict[
    str,
    type[MatchQueueJoinedEvent] | type[MatchFoundEvent] | type[MatchStartedEvent] | type[MatchEndedEvent],
] = {
    "queue_joined": MatchQueueJoinedEvent,
    "match_found": MatchFoundEvent,
    "match_started": MatchStartedEvent,
    "match_ended": MatchEndedEvent,
}


class ServerMetricsPayload(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    server_id: str = Field(min_length=1)
    region: str = Field(min_length=1)
    player_count: int = Field(ge=0)
    capacity: int = Field(ge=1)
    active_matches: int = Field(ge=0)
    cpu_pct: float = Field(ge=0, le=100)
    tick_rate_hz: float = Field(gt=0)
    ping_ms: float = Field(ge=0)
    packet_loss_pct: float = Field(ge=0, le=100)
    degraded: bool = False


class ServerMetricsEvent(EventEnvelope[ServerMetricsPayload]):
    event_type: Literal["snapshot"]
    payload: ServerMetricsPayload


SERVER_METRICS_EVENT_CLASSES: dict[str, type[ServerMetricsEvent]] = {
    "snapshot": ServerMetricsEvent,
}


class PurchaseCommon(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    player_id: str = Field(min_length=1)
    session_id: str = Field(min_length=1)
    transaction_id: str = Field(min_length=1)
    sku: str = Field(min_length=1)
    product_type: str = Field(min_length=1)
    quantity: int = Field(ge=1)
    amount_cents: int = Field(ge=1)
    currency: str = Field(min_length=3, max_length=3)
    region: str = Field(min_length=1)
    platform: str = Field(min_length=1)


class PurchasePayload(PurchaseCommon):
    payment_method: str = Field(min_length=1)


class RefundPayload(PurchaseCommon):
    reason: str = Field(min_length=1)


class PurchaseMadeEvent(EventEnvelope[PurchasePayload]):
    event_type: Literal["purchase"]
    payload: PurchasePayload


class PurchaseRefundedEvent(EventEnvelope[RefundPayload]):
    event_type: Literal["refund"]
    payload: RefundPayload


PurchaseEvent = PurchaseMadeEvent | PurchaseRefundedEvent

PURCHASE_EVENT_CLASSES: dict[
    str, type[PurchaseMadeEvent] | type[PurchaseRefundedEvent]
] = {
    "purchase": PurchaseMadeEvent,
    "refund": PurchaseRefundedEvent,
}


class PlayerReportPayload(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    reporter_id: str = Field(min_length=1)
    target_id: str = Field(min_length=1)
    match_id: str = Field(min_length=1)
    game_id: str = Field(min_length=1)
    mode: str = Field(min_length=1)
    region: str = Field(min_length=1)
    reason: str = Field(min_length=1)
    source: str = Field(min_length=1)


class PlayerReportEvent(EventEnvelope[PlayerReportPayload]):
    event_type: Literal["player_report"]
    payload: PlayerReportPayload


ReportEvent = PlayerReportEvent

REPORT_EVENT_CLASSES: dict[str, type[PlayerReportEvent]] = {
    "player_report": PlayerReportEvent,
}


class GameplayCommon(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    player_id: str = Field(min_length=1)
    session_id: str = Field(min_length=1)
    match_id: str = Field(min_length=1)
    team_id: str = Field(min_length=1)
    game_id: str = Field(min_length=1)
    mode: str = Field(min_length=1)
    region: str = Field(min_length=1)
    server_id: str = Field(min_length=1)


class CombatPayload(GameplayCommon):
    weapon: str = Field(min_length=1)
    headshot: bool
    reaction_time_ms: int = Field(ge=0)
    pre_aimed: bool


class DamagePayload(CombatPayload):
    engagement_id: str = Field(min_length=1)
    target_id: str = Field(min_length=1)
    damage: int = Field(ge=0)
    shots_fired: int = Field(ge=1)
    shots_hit: int = Field(ge=0)

    @model_validator(mode="after")
    def valid_shots(self) -> "DamagePayload":
        if self.shots_hit > self.shots_fired:
            raise ValueError("shots_hit must be <= shots_fired")
        return self


class KillPayload(CombatPayload):
    engagement_id: str = Field(min_length=1)
    victim_id: str = Field(min_length=1)
    shots_fired: int = Field(ge=1)
    shots_hit: int = Field(ge=0)

    @model_validator(mode="after")
    def valid_shots(self) -> "KillPayload":
        if self.shots_hit > self.shots_fired:
            raise ValueError("shots_hit must be <= shots_fired")
        return self


class DeathPayload(GameplayCommon):
    engagement_id: str = Field(min_length=1)
    killer_id: str = Field(min_length=1)
    weapon: str = Field(min_length=1)
    headshot: bool


class ScorePayload(GameplayCommon):
    points: int = Field(ge=0)
    reason: str = Field(min_length=1)
    score_after: int = Field(ge=0)


class ItemUsePayload(GameplayCommon):
    item: str = Field(min_length=1)
    quantity: int = Field(ge=1)


class GameplayDamageEvent(EventEnvelope[DamagePayload]):
    event_type: Literal["damage"]
    payload: DamagePayload


class GameplayKillEvent(EventEnvelope[KillPayload]):
    event_type: Literal["kill"]
    payload: KillPayload


class GameplayDeathEvent(EventEnvelope[DeathPayload]):
    event_type: Literal["death"]
    payload: DeathPayload


class GameplayScoreEvent(EventEnvelope[ScorePayload]):
    event_type: Literal["score"]
    payload: ScorePayload


class GameplayItemUseEvent(EventEnvelope[ItemUsePayload]):
    event_type: Literal["item_use"]
    payload: ItemUsePayload


GameplayEvent = (
    GameplayDamageEvent
    | GameplayKillEvent
    | GameplayDeathEvent
    | GameplayScoreEvent
    | GameplayItemUseEvent
)

GAMEPLAY_EVENT_CLASSES: dict[
    str,
    type[GameplayDamageEvent]
    | type[GameplayKillEvent]
    | type[GameplayDeathEvent]
    | type[GameplayScoreEvent]
    | type[GameplayItemUseEvent],
] = {
    "damage": GameplayDamageEvent,
    "kill": GameplayKillEvent,
    "death": GameplayDeathEvent,
    "score": GameplayScoreEvent,
    "item_use": GameplayItemUseEvent,
}

TOPIC_EVENT_CLASSES: dict[str, dict[str, type[EventEnvelope[Any]]]] = {
    SESSION_TOPIC: SESSION_EVENT_CLASSES,
    MATCH_TOPIC: MATCH_EVENT_CLASSES,
    GAMEPLAY_TOPIC: GAMEPLAY_EVENT_CLASSES,
    PURCHASES_TOPIC: PURCHASE_EVENT_CLASSES,
    REPORTS_TOPIC: REPORT_EVENT_CLASSES,
    SERVER_METRICS_TOPIC: SERVER_METRICS_EVENT_CLASSES,
}


def serialize_event(event: EventEnvelope[Any]) -> bytes:
    """Serialise a validated event into the canonical JSON wire format."""

    return event.model_dump_json().encode("utf-8")


def _parse_event_with(
    raw: bytes | str, classes: dict[str, Any], label: str
) -> EventEnvelope[Any]:
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError("event payload must be a JSON object")
    event_type = data.get("event_type")
    event_class = classes.get(event_type) if isinstance(event_type, str) else None
    if event_class is None:
        raise ValueError(f"unknown {label} event_type: {event_type!r}")
    return event_class.model_validate(data)


def parse_session_event(raw: bytes | str) -> SessionEvent:
    """Validate raw JSON as one of the known session events."""

    return _parse_event_with(raw, SESSION_EVENT_CLASSES, "session")  # type: ignore[return-value]


def parse_match_event(raw: bytes | str) -> MatchEvent:
    """Validate raw JSON as one of the known match lifecycle events."""

    return _parse_event_with(raw, MATCH_EVENT_CLASSES, "match")  # type: ignore[return-value]


def parse_server_metrics_event(raw: bytes | str) -> ServerMetricsEvent:
    """Validate raw JSON as a server metric snapshot."""

    return _parse_event_with(raw, SERVER_METRICS_EVENT_CLASSES, "server metrics")  # type: ignore[return-value]


def parse_gameplay_event(raw: bytes | str) -> GameplayEvent:
    """Validate raw JSON as one of the known gameplay events."""

    return _parse_event_with(raw, GAMEPLAY_EVENT_CLASSES, "gameplay")  # type: ignore[return-value]


def parse_purchase_event(raw: bytes | str) -> PurchaseEvent:
    """Validate raw JSON as one of the known purchase events."""

    return _parse_event_with(raw, PURCHASE_EVENT_CLASSES, "purchase")  # type: ignore[return-value]


def parse_report_event(raw: bytes | str) -> ReportEvent:
    """Validate raw JSON as a player report."""

    return _parse_event_with(raw, REPORT_EVENT_CLASSES, "report")  # type: ignore[return-value]


def parse_event(topic: str, raw: bytes | str) -> EventEnvelope[Any]:
    """Validate raw JSON for a known topic."""

    classes = TOPIC_EVENT_CLASSES.get(topic)
    if classes is None:
        raise ValueError(f"unknown topic: {topic!r}")
    return _parse_event_with(raw, classes, topic)


def event_key(topic: str, event: EventEnvelope[Any]) -> str:
    """Return the canonical Kafka key for an event topic."""

    if topic == REPORTS_TOPIC:
        return getattr(event.payload, "reporter_id")
    if topic == SERVER_METRICS_TOPIC:
        return getattr(event.payload, "server_id")
    if topic in {
        SESSION_TOPIC,
        MATCH_TOPIC,
        GAMEPLAY_TOPIC,
        PURCHASES_TOPIC,
    }:
        return getattr(event.payload, "player_id")
    raise ValueError(f"unknown topic: {topic!r}")
