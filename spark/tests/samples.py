"""Deterministic samples built through the generator's event contracts."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from generators.contracts import (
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
    serialize_event,
)

EVENT_CLASSES = {
    SESSION_TOPIC: SESSION_EVENT_CLASSES,
    MATCH_TOPIC: MATCH_EVENT_CLASSES,
    GAMEPLAY_TOPIC: GAMEPLAY_EVENT_CLASSES,
    PURCHASES_TOPIC: PURCHASE_EVENT_CLASSES,
    REPORTS_TOPIC: REPORT_EVENT_CLASSES,
    SERVER_METRICS_TOPIC: SERVER_METRICS_EVENT_CLASSES,
}

BASE_TIME = datetime(2026, 1, 5, 18, 0, tzinfo=UTC)


@dataclass(frozen=True)
class Sample:
    topic: str
    event_type: str
    event: EventEnvelope[Any]

    @property
    def raw(self) -> bytes:
        return serialize_event(self.event)


def all_samples() -> list[Sample]:
    return [
        sample_for(topic, event_type)
        for topic, classes in EVENT_CLASSES.items()
        for event_type in classes
    ]


def sample_for(topic: str, event_type: str) -> Sample:
    event_class = EVENT_CLASSES[topic][event_type]
    event = event_class(
        event_id=f"event-{topic}-{event_type}",
        event_type=event_type,
        event_time=BASE_TIME,
        ingest_time=BASE_TIME,
        schema_version=1,
        producer_id="test",
        payload=_payload_for(topic, event_type),
    )
    return Sample(topic=topic, event_type=event_type, event=event)


def _payload_for(topic: str, event_type: str) -> Any:
    if topic == SESSION_TOPIC:
        payload = {
            "player_id": "player-1",
            "session_id": "session-1",
            "device_id": "device-1",
            "platform": "pc",
            "client_version": "1.0.0",
            "ip_region": "eu-west",
        }
        if event_type == "heartbeat":
            payload["heartbeat_seq"] = 3
        elif event_type == "logout":
            payload["reason"] = "user_exit"
            payload["session_duration_ms"] = 60_000
        return payload

    if topic == MATCH_TOPIC:
        payload = {
            "player_id": "player-1",
            "session_id": "session-1",
            "game_id": "arena",
            "mode": "casual_5v5",
            "region": "eu-west",
            "ranked": False,
        }
        if event_type == "queue_joined":
            payload["queue_ticket_id"] = "ticket-1"
        elif event_type == "match_found":
            payload.update(
                queue_ticket_id="ticket-1",
                match_id="match-1",
                queue_time_ms=12_000,
                server_id="server-1",
            )
        elif event_type == "match_started":
            payload.update(
                match_id="match-1", team_id="team-1", server_id="server-1"
            )
        elif event_type == "match_ended":
            payload.update(
                match_id="match-1",
                team_id="team-1",
                server_id="server-1",
                duration_ms=600_000,
                won=True,
            )
        return payload

    if topic == GAMEPLAY_TOPIC:
        payload = {
            "player_id": "player-1",
            "session_id": "session-1",
            "match_id": "match-1",
            "team_id": "team-1",
            "game_id": "arena",
            "mode": "casual_5v5",
            "region": "eu-west",
            "server_id": "server-1",
        }
        if event_type in {"damage", "kill"}:
            payload.update(
                weapon="rifle",
                headshot=True,
                reaction_time_ms=240,
                pre_aimed=False,
                engagement_id="engagement-1",
                shots_fired=5,
                shots_hit=3,
            )
            if event_type == "damage":
                payload.update(target_id="player-2", damage=42)
            else:
                payload["victim_id"] = "player-2"
        elif event_type == "death":
            payload.update(
                engagement_id="engagement-1",
                killer_id="player-2",
                weapon="rifle",
                headshot=False,
            )
        elif event_type == "score":
            payload.update(points=100, reason="capture", score_after=250)
        elif event_type == "item_use":
            payload.update(item="medkit", quantity=1)
        return payload

    if topic == PURCHASES_TOPIC:
        payload = {
            "player_id": "player-1",
            "session_id": "session-1",
            "transaction_id": "transaction-1",
            "sku": "battle_pass",
            "product_type": "cosmetic",
            "quantity": 1,
            "amount_cents": 999,
            "currency": "USD",
            "region": "eu-west",
            "platform": "pc",
        }
        if event_type == "purchase":
            payload["payment_method"] = "card"
        else:
            payload["reason"] = "requested"
        return payload

    if topic == REPORTS_TOPIC:
        return {
            "reporter_id": "player-1",
            "target_id": "player-2",
            "match_id": "match-1",
            "game_id": "arena",
            "mode": "casual_5v5",
            "region": "eu-west",
            "reason": "aim",
            "source": "in_game",
        }

    if topic == SERVER_METRICS_TOPIC:
        return {
            "server_id": "server-1",
            "region": "eu-west",
            "player_count": 120,
            "capacity": 400,
            "active_matches": 8,
            "cpu_pct": 61.5,
            "tick_rate_hz": 59.8,
            "ping_ms": 24.0,
            "packet_loss_pct": 0.1,
            "degraded": False,
        }

    raise AssertionError(f"no sample payload for {topic}/{event_type}")
