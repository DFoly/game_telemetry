"""Delivery timing. Later milestones add late flushes, duplicates and skew here."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

from .config import ScenarioConfig
from .randomness import unit_for


@dataclass(frozen=True, slots=True)
class DeliveryPolicy:
    seed: int
    min_delay_ms: int
    max_delay_ms: int

    @classmethod
    def from_config(cls, config: ScenarioConfig) -> "DeliveryPolicy":
        return cls(
            seed=config.seed,
            min_delay_ms=config.delivery.min_ingest_delay_ms,
            max_delay_ms=config.delivery.max_ingest_delay_ms,
        )

    def ingest_time(self, event_id: str, event_time: datetime) -> datetime:
        span = self.max_delay_ms - self.min_delay_ms + 1
        delay_ms = self.min_delay_ms + int(unit_for(self.seed, "delivery", event_id) * span)
        return event_time + timedelta(milliseconds=delay_ms)
