"""Deterministic delivery timing and messy-delivery noise policy."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timedelta

from .config import ScenarioConfig
from .randomness import unit_for


@dataclass(frozen=True, slots=True)
class DeliveryPolicy:
    seed: int
    min_delay_ms: int
    max_delay_ms: int
    duplicate_probability: float = 0.0
    duplicate_delay_min_ms: int = 100
    duplicate_delay_max_ms: int = 2000
    late_flush_probability: float = 0.0
    late_flush_min_seconds: float = 60.0
    late_flush_max_seconds: float = 1800.0
    clock_skew_probability: float = 0.0
    clock_skew_max_ms: int = 0
    malformed_probability: float = 0.0
    schema_change_probability: float = 0.0

    @classmethod
    def from_config(cls, config: ScenarioConfig) -> "DeliveryPolicy":
        delivery = config.delivery
        return cls(
            seed=config.seed,
            min_delay_ms=delivery.min_ingest_delay_ms,
            max_delay_ms=delivery.max_ingest_delay_ms,
            duplicate_probability=delivery.duplicate_probability,
            duplicate_delay_min_ms=delivery.duplicate_delay_min_ms,
            duplicate_delay_max_ms=delivery.duplicate_delay_max_ms,
            late_flush_probability=delivery.late_flush_probability,
            late_flush_min_seconds=delivery.late_flush_min_seconds,
            late_flush_max_seconds=delivery.late_flush_max_seconds,
            clock_skew_probability=delivery.clock_skew_probability,
            clock_skew_max_ms=delivery.clock_skew_max_ms,
            malformed_probability=delivery.malformed_probability,
            schema_change_probability=delivery.schema_change_probability,
        )

    def _unit(self, label: str, event_id: str) -> float:
        return unit_for(self.seed, label, event_id)

    def late_flush_delay_ms(self, event_id: str) -> int:
        if self.late_flush_probability <= 0:
            return 0
        if self._unit("delivery_late", event_id) >= self.late_flush_probability:
            return 0
        span = self.late_flush_max_seconds - self.late_flush_min_seconds
        seconds = self.late_flush_min_seconds + self._unit("delivery_late_value", event_id) * span
        return int(round(seconds * 1000))

    def clock_skew_delta_ms(self, event_id: str) -> int:
        """Signed producer-clock skew applied to the ingest timestamp."""

        if self.clock_skew_probability <= 0 or self.clock_skew_max_ms <= 0:
            return 0
        if self._unit("delivery_skew", event_id) >= self.clock_skew_probability:
            return 0
        draw = self._unit("delivery_skew_value", event_id)
        return int(round((draw * 2.0 - 1.0) * self.clock_skew_max_ms))

    def delay_ms(self, event_id: str) -> int:
        span = self.max_delay_ms - self.min_delay_ms + 1
        base_ms = self.min_delay_ms + int(self._unit("delivery", event_id) * span)
        delay = base_ms + self.late_flush_delay_ms(event_id)
        delay += self.clock_skew_delta_ms(event_id)
        return max(0, delay)

    def ingest_time(self, event_id: str, event_time: datetime) -> datetime:
        return event_time + timedelta(milliseconds=self.delay_ms(event_id))

    def duplicate_delay_ms(self, event_id: str) -> int | None:
        if self.duplicate_probability <= 0:
            return None
        if self._unit("delivery_duplicate", event_id) >= self.duplicate_probability:
            return None
        span = self.duplicate_delay_max_ms - self.duplicate_delay_min_ms
        delay = self.duplicate_delay_min_ms + int(
            self._unit("delivery_duplicate_value", event_id) * span
        )
        return max(0, delay)

    def corruption_kind(self, event_id: str) -> str:
        if (
            self.malformed_probability > 0
            and self._unit("delivery_malformed", event_id)
            < self.malformed_probability
        ):
            return "malformed"
        if (
            self.schema_change_probability > 0
            and self._unit("delivery_schema", event_id)
            < self.schema_change_probability
        ):
            return "schema_changed"
        return "normal"

    def corrupt(self, event_id: str, raw: bytes) -> tuple[bytes | None, str]:
        """Return an optional replacement wire value and its noise kind."""

        kind = self.corruption_kind(event_id)
        if kind == "malformed":
            value = (
                b'{"event_id":"'
                + event_id.encode("ascii")
                + b'","event_type":"heartbeat","payload":{'
            )
            return value, kind
        if kind == "schema_changed":
            data = json.loads(raw)
            data["schema_version"] = int(data.get("schema_version", 1)) + 1
            payload = data.get("payload")
            if isinstance(payload, dict):
                payload["new_field"] = "unexpected"
            value = json.dumps(data, separators=(",", ":")).encode("utf-8")
            return value, kind
        return None, "normal"
