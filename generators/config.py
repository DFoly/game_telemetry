"""Scenario configuration for the synthetic telemetry generator."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

GENERATOR_DIR = Path(__file__).resolve().parent
DEFAULT_SCENARIO_PATH = GENERATOR_DIR / "scenarios" / "demo.yaml"


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid")


class WeightedItem(_Model):
    name: str = Field(min_length=1)
    weight: float = Field(gt=0)


class RegionConfig(_Model):
    name: str = Field(min_length=1)
    timezone: str
    weight: float = Field(gt=0)
    countries: list[str] = Field(min_length=1)
    server_count: int = Field(ge=1)
    server_capacity: int = Field(ge=1)

    @field_validator("timezone")
    @classmethod
    def valid_timezone(cls, value: str) -> str:
        try:
            ZoneInfo(value)
        except ZoneInfoNotFoundError as exc:
            raise ValueError(f"unknown timezone: {value}") from exc
        return value


class PlatformConfig(_Model):
    name: str = Field(min_length=1)
    weight: float = Field(gt=0)
    operating_systems: list[str] = Field(min_length=1)


class ModeConfig(_Model):
    game_id: str = Field(min_length=1)
    mode: str = Field(min_length=1)
    max_team_size: int = Field(ge=1)
    ranked: bool
    weight: float = Field(gt=0)


class PopulationConfig(_Model):
    existing_players: int = Field(ge=0)
    history_days: int = Field(ge=1)
    signups_per_day: float = Field(ge=0)
    secondary_device_probability: float = Field(ge=0, le=1)
    plan_weights: list[WeightedItem] = Field(min_length=1)
    birth_year_buckets: list[str] = Field(min_length=1)


class ActivityTierConfig(_Model):
    name: str = Field(min_length=1)
    weight: float = Field(gt=0)
    daily_play_probability: float = Field(ge=0, le=1)
    session_count_probs: list[float] = Field(min_length=1, max_length=4)

    @field_validator("session_count_probs")
    @classmethod
    def valid_session_probs(cls, values: list[float]) -> list[float]:
        if any(value < 0 for value in values) or sum(values) <= 0:
            raise ValueError("session_count_probs must be non-negative with a positive sum")
        return values


class LifetimeSegmentConfig(_Model):
    name: str = Field(min_length=1)
    weight: float = Field(gt=0)
    min_days: int = Field(ge=1)
    max_days: int = Field(ge=1)

    @model_validator(mode="after")
    def ordered_days(self) -> "LifetimeSegmentConfig":
        if self.max_days < self.min_days:
            raise ValueError("max_days must be greater than or equal to min_days")
        return self


class SessionConfig(_Model):
    min_minutes: float = Field(gt=0)
    median_minutes: float = Field(gt=0)
    sigma: float = Field(gt=0)
    max_minutes: float = Field(gt=0)
    heartbeat_interval_seconds: float = Field(gt=0)
    heartbeat_jitter_seconds: float = Field(ge=0)
    rest_min_seconds: float = Field(ge=0)
    rest_max_seconds: float = Field(ge=0)

    @model_validator(mode="after")
    def coherent_ranges(self) -> "SessionConfig":
        if not self.min_minutes <= self.median_minutes <= self.max_minutes:
            raise ValueError("require min_minutes <= median_minutes <= max_minutes")
        if self.rest_max_seconds < self.rest_min_seconds:
            raise ValueError("rest_max_seconds must be >= rest_min_seconds")
        if self.heartbeat_jitter_seconds >= self.heartbeat_interval_seconds:
            raise ValueError("heartbeat_jitter_seconds must be less than heartbeat_interval_seconds")
        return self


class DeliveryConfig(_Model):
    min_ingest_delay_ms: int = Field(ge=0)
    max_ingest_delay_ms: int = Field(ge=0)
    duplicate_probability: float = Field(default=0.0, ge=0, le=1)
    duplicate_delay_min_ms: int = Field(default=100, ge=0)
    duplicate_delay_max_ms: int = Field(default=2000, ge=0)
    late_flush_probability: float = Field(default=0.0, ge=0, le=1)
    late_flush_min_seconds: float = Field(default=60.0, ge=0)
    late_flush_max_seconds: float = Field(default=1800.0, ge=0)
    clock_skew_probability: float = Field(default=0.0, ge=0, le=1)
    clock_skew_max_ms: int = Field(default=0, ge=0)
    malformed_probability: float = Field(default=0.0, ge=0, le=1)
    schema_change_probability: float = Field(default=0.0, ge=0, le=1)

    @model_validator(mode="after")
    def ordered_delays(self) -> "DeliveryConfig":
        if self.max_ingest_delay_ms < self.min_ingest_delay_ms:
            raise ValueError("max_ingest_delay_ms must be >= min_ingest_delay_ms")
        if self.duplicate_delay_max_ms < self.duplicate_delay_min_ms:
            raise ValueError(
                "duplicate_delay_max_ms must be >= duplicate_delay_min_ms"
            )
        if self.late_flush_max_seconds < self.late_flush_min_seconds:
            raise ValueError(
                "late_flush_max_seconds must be >= late_flush_min_seconds"
            )
        return self


class MatchmakingConfig(_Model):
    enabled: bool = True
    queue_probability: float = Field(default=0.55, ge=0, le=1)
    queue_delay_min_seconds: float = Field(default=5.0, ge=0)
    queue_delay_max_seconds: float = Field(default=60.0, ge=0)
    post_match_delay_min_seconds: float = Field(default=15.0, ge=0)
    post_match_delay_max_seconds: float = Field(default=180.0, ge=0)
    tick_seconds: float = Field(default=2.0, gt=0)
    skill_window_initial: float = Field(default=0.5, gt=0)
    skill_window_max: float = Field(default=2.5, gt=0)
    skill_window_expansion_per_second: float = Field(default=0.03, ge=0)
    max_queue_seconds: float = Field(default=300.0, gt=0)
    match_start_delay_seconds: float = Field(default=6.0, ge=0)
    match_duration_min_seconds: float = Field(default=480.0, gt=0)
    match_duration_max_seconds: float = Field(default=1800.0, gt=0)

    @model_validator(mode="after")
    def coherent_ranges(self) -> "MatchmakingConfig":
        if self.queue_delay_max_seconds < self.queue_delay_min_seconds:
            raise ValueError("queue_delay_max_seconds must be >= queue_delay_min_seconds")
        if self.post_match_delay_max_seconds < self.post_match_delay_min_seconds:
            raise ValueError(
                "post_match_delay_max_seconds must be >= post_match_delay_min_seconds"
            )
        if self.skill_window_max < self.skill_window_initial:
            raise ValueError("skill_window_max must be >= skill_window_initial")
        if self.match_duration_max_seconds < self.match_duration_min_seconds:
            raise ValueError(
                "match_duration_max_seconds must be >= match_duration_min_seconds"
            )
        return self


class ServerMetricsConfig(_Model):
    enabled: bool = True
    interval_seconds: float = Field(default=30.0, gt=0)
    cpu_base_pct: float = Field(default=6.0, ge=0, le=100)
    cpu_load_span_pct: float = Field(default=70.0, ge=0)
    cpu_noise_pct: float = Field(default=1.5, ge=0)
    tick_rate_base_hz: float = Field(default=60.0, gt=0)
    tick_rate_load_drop_hz: float = Field(default=6.0, ge=0)
    tick_rate_noise_hz: float = Field(default=0.4, ge=0)
    ping_base_ms: float = Field(default=22.0, ge=0)
    ping_load_span_ms: float = Field(default=25.0, ge=0)
    ping_noise_ms: float = Field(default=4.0, ge=0)
    packet_loss_base_pct: float = Field(default=0.15, ge=0, le=100)
    packet_loss_load_span_pct: float = Field(default=1.2, ge=0)
    packet_loss_noise_pct: float = Field(default=0.15, ge=0)


class IncidentConfig(_Model):
    server_id: str = Field(min_length=1)
    start_after_minutes: float = Field(ge=0)
    duration_minutes: float = Field(gt=0)
    latency_add_ms: float = Field(default=0.0, ge=0)
    packet_loss_add_pct: float = Field(default=0.0, ge=0, le=100)
    tick_rate_factor: float = Field(default=1.0, gt=0, le=1.0)
    capacity_factor: float = Field(default=1.0, gt=0, le=1.0)


class GameplayConfig(_Model):
    enabled: bool = True
    engagements_per_player_minute: float = Field(default=0.6, gt=0)
    kill_probability_base: float = Field(default=0.26, ge=0, le=1)
    kill_probability_skill_weight: float = Field(default=0.10, ge=0, le=1)
    damage_min: int = Field(default=15, ge=0)
    damage_max: int = Field(default=85, ge=0)
    kill_damage_min: int = Field(default=80, ge=0)
    kill_damage_max: int = Field(default=125, ge=0)
    weapon_weights: list[WeightedItem] = Field(
        default_factory=lambda: [
            WeightedItem(name="rifle", weight=0.45),
            WeightedItem(name="smg", weight=0.25),
            WeightedItem(name="sniper", weight=0.10),
            WeightedItem(name="shotgun", weight=0.15),
            WeightedItem(name="pistol", weight=0.05),
        ],
        min_length=1,
    )
    item_weights: list[WeightedItem] = Field(
        default_factory=lambda: [
            WeightedItem(name="medkit", weight=0.45),
            WeightedItem(name="utility", weight=0.35),
            WeightedItem(name="ultimate", weight=0.20),
        ],
        min_length=1,
    )
    score_per_kill: int = Field(default=100, ge=1)
    accuracy_base: float = Field(default=0.28, ge=0, le=1)
    accuracy_skill_weight: float = Field(default=0.07, ge=0, le=0.5)
    headshot_base: float = Field(default=0.14, ge=0, le=1)
    headshot_skill_weight: float = Field(default=0.035, ge=0, le=0.5)
    reaction_base_ms: float = Field(default=520.0, gt=0)
    reaction_skill_reduction_ms: float = Field(default=65.0, ge=0)
    reaction_noise_ms: float = Field(default=70.0, ge=0)
    pre_aim_base: float = Field(default=0.12, ge=0, le=1)
    pre_aim_skill_weight: float = Field(default=0.025, ge=0, le=0.5)
    latency_accuracy_penalty_per_100ms: float = Field(default=0.04, ge=0, le=1)
    packet_loss_reaction_penalty_ms_per_pct: float = Field(default=8.0, ge=0)
    item_use_per_player_minute: float = Field(default=0.2, ge=0)

    @model_validator(mode="after")
    def coherent_ranges(self) -> "GameplayConfig":
        if self.damage_max < self.damage_min:
            raise ValueError("damage_max must be >= damage_min")
        if self.kill_damage_max < self.kill_damage_min:
            raise ValueError("kill_damage_max must be >= kill_damage_min")
        return self


class SkuConfig(_Model):
    sku: str = Field(min_length=1)
    product_type: str = Field(min_length=1)
    weight: float = Field(gt=0)
    min_price_cents: int = Field(ge=1)
    max_price_cents: int = Field(ge=1)

    @model_validator(mode="after")
    def ordered_prices(self) -> "SkuConfig":
        if self.max_price_cents < self.min_price_cents:
            raise ValueError("max_price_cents must be >= min_price_cents")
        return self


class PurchaseConfig(_Model):
    enabled: bool = True
    session_purchase_probability: float = Field(default=0.03, ge=0, le=1)
    max_purchases_per_session: int = Field(default=3, ge=1)
    plan_multipliers: dict[str, float] = Field(
        default_factory=lambda: {"free": 1.0, "plus": 2.0}
    )
    activity_multipliers: dict[str, float] = Field(default_factory=dict)
    refund_probability: float = Field(default=0.02, ge=0, le=1)
    refund_delay_min_minutes: float = Field(default=15.0, ge=0)
    refund_delay_max_minutes: float = Field(default=1440.0, ge=0)
    default_currency: str = Field(default="USD", min_length=3, max_length=3)
    currency_by_region: dict[str, str] = Field(default_factory=dict)
    payment_methods: list[WeightedItem] = Field(
        default_factory=lambda: [
            WeightedItem(name="card", weight=0.70),
            WeightedItem(name="wallet", weight=0.22),
            WeightedItem(name="store_credit", weight=0.08),
        ],
        min_length=1,
    )
    refund_reasons: list[WeightedItem] = Field(
        default_factory=lambda: [
            WeightedItem(name="requested", weight=0.60),
            WeightedItem(name="accidental", weight=0.30),
            WeightedItem(name="fraud", weight=0.10),
        ],
        min_length=1,
    )
    skus: list[SkuConfig] = Field(
        default_factory=lambda: [
            SkuConfig(
                sku="skin_rare",
                product_type="cosmetic",
                weight=0.45,
                min_price_cents=499,
                max_price_cents=999,
            ),
            SkuConfig(
                sku="battle_pass",
                product_type="season_pass",
                weight=0.25,
                min_price_cents=999,
                max_price_cents=1999,
            ),
            SkuConfig(
                sku="currency_pack",
                product_type="currency",
                weight=0.20,
                min_price_cents=199,
                max_price_cents=4999,
            ),
            SkuConfig(
                sku="cosmetic_bundle",
                product_type="cosmetic",
                weight=0.10,
                min_price_cents=1499,
                max_price_cents=2999,
            ),
        ],
        min_length=1,
    )

    @model_validator(mode="after")
    def coherent_ranges(self) -> "PurchaseConfig":
        if self.refund_delay_max_minutes < self.refund_delay_min_minutes:
            raise ValueError(
                "refund_delay_max_minutes must be >= refund_delay_min_minutes"
            )
        if any(value < 0 for value in self.plan_multipliers.values()):
            raise ValueError("plan_multipliers must be non-negative")
        if any(value < 0 for value in self.activity_multipliers.values()):
            raise ValueError("activity_multipliers must be non-negative")
        if any(len(currency) != 3 for currency in self.currency_by_region.values()):
            raise ValueError("currency_by_region values must be three-letter codes")
        return self


class ReportsConfig(_Model):
    enabled: bool = True
    report_probability: float = Field(default=0.03, ge=0, le=1)
    cheater_target_weight: float = Field(default=4.0, ge=0)
    cheater_report_multiplier: float = Field(default=8.0, ge=0)
    delay_min_seconds: float = Field(default=15.0, ge=0)
    delay_max_seconds: float = Field(default=600.0, ge=0)
    reason_weights: list[WeightedItem] = Field(
        default_factory=lambda: [
            WeightedItem(name="griefing", weight=0.45),
            WeightedItem(name="abusive_chat", weight=0.35),
            WeightedItem(name="other", weight=0.20),
        ],
        min_length=1,
    )
    cheater_reason_weights: list[WeightedItem] = Field(
        default_factory=lambda: [
            WeightedItem(name="aimbot", weight=0.55),
            WeightedItem(name="wallhack", weight=0.35),
            WeightedItem(name="other", weight=0.10),
        ],
        min_length=1,
    )

    @model_validator(mode="after")
    def coherent_ranges(self) -> "ReportsConfig":
        if self.delay_max_seconds < self.delay_min_seconds:
            raise ValueError("delay_max_seconds must be >= delay_min_seconds")
        return self


class CheaterConfig(_Model):
    enabled: bool = True
    prevalence: float = Field(default=0.012, ge=0, le=1)
    aim_share: float = Field(default=0.6, ge=0, le=1)
    intensity_min: float = Field(default=0.6, ge=0, le=2)
    intensity_max: float = Field(default=1.0, ge=0, le=2)
    aim_accuracy_bonus: float = Field(default=0.20, ge=0, le=1)
    aim_headshot_bonus: float = Field(default=0.25, ge=0, le=1)
    aim_reaction_reduction_ms: float = Field(default=100.0, ge=0)
    aim_kill_bonus: float = Field(default=0.18, ge=0, le=1)
    info_pre_aim_bonus: float = Field(default=0.38, ge=0, le=1)
    info_reaction_reduction_ms: float = Field(default=55.0, ge=0)
    info_kill_bonus: float = Field(default=0.15, ge=0, le=1)
    info_survival_bonus: float = Field(default=0.5, ge=0, le=2)

    @model_validator(mode="after")
    def coherent_ranges(self) -> "CheaterConfig":
        if self.intensity_max < self.intensity_min:
            raise ValueError("intensity_max must be >= intensity_min")
        return self


class ScenarioConfig(_Model):
    seed: int
    producer_id: str = Field(min_length=1)
    start_time: datetime
    duration_hours: float = Field(gt=0)
    warmup_minutes: int = Field(ge=0)
    schema_version: int = Field(ge=1)

    regions: list[RegionConfig] = Field(min_length=1)
    platforms: list[PlatformConfig] = Field(min_length=1)
    client_versions: list[WeightedItem] = Field(min_length=1)
    modes: list[ModeConfig] = Field(min_length=1)

    population: PopulationConfig
    activity_tiers: list[ActivityTierConfig] = Field(min_length=1)
    lifetime_segments: list[LifetimeSegmentConfig] = Field(min_length=1)
    session: SessionConfig
    hour_weights: list[float] = Field(min_length=24, max_length=24)
    weekend_activity_multiplier: float = Field(gt=0)
    delivery: DeliveryConfig
    matchmaking: MatchmakingConfig = Field(default_factory=MatchmakingConfig)
    gameplay: GameplayConfig = Field(default_factory=GameplayConfig)
    cheaters: CheaterConfig = Field(default_factory=CheaterConfig)
    purchases: PurchaseConfig = Field(default_factory=PurchaseConfig)
    reports: ReportsConfig = Field(default_factory=ReportsConfig)
    server_metrics: ServerMetricsConfig = Field(default_factory=ServerMetricsConfig)
    incidents: list[IncidentConfig] = Field(default_factory=list)

    @field_validator("start_time")
    @classmethod
    def utc_start_time(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("start_time must include a timezone offset")
        return value.astimezone(UTC)

    @field_validator("hour_weights")
    @classmethod
    def valid_hour_weights(cls, values: list[float]) -> list[float]:
        if any(value < 0 for value in values) or sum(values) <= 0:
            raise ValueError("hour_weights must be non-negative with a positive sum")
        return values

    @model_validator(mode="after")
    def unique_names(self) -> "ScenarioConfig":
        groups = {
            "region": [r.name for r in self.regions],
            "platform": [p.name for p in self.platforms],
            "activity tier": [t.name for t in self.activity_tiers],
            "lifetime segment": [s.name for s in self.lifetime_segments],
            "mode": [m.mode for m in self.modes],
        }
        for label, names in groups.items():
            if len(names) != len(set(names)):
                raise ValueError(f"duplicate {label} name")
        valid_servers = {
            f"{region.name}-srv-{index:03d}"
            for region in self.regions
            for index in range(1, region.server_count + 1)
        }
        for incident in self.incidents:
            if incident.server_id not in valid_servers:
                raise ValueError(f"incident references unknown server: {incident.server_id}")
        return self

    @property
    def end_time(self) -> datetime:
        return self.start_time + timedelta(hours=self.duration_hours)

    @property
    def warmup_start(self) -> datetime:
        return self.start_time - timedelta(minutes=self.warmup_minutes)

    def region(self, name: str) -> RegionConfig:
        for region in self.regions:
            if region.name == name:
                return region
        raise KeyError(name)

    def with_overrides(self, **overrides: Any) -> "ScenarioConfig":
        """Return a validated copy with top-level fields replaced."""

        data = self.model_dump(mode="python")
        data.update(overrides)
        return ScenarioConfig.model_validate(data)


def load_config(path: str | Path | None = None) -> ScenarioConfig:
    """Load a YAML scenario, defaulting to the bundled demo scenario."""

    config_path = Path(path) if path is not None else DEFAULT_SCENARIO_PATH
    raw = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"{config_path} must contain a YAML mapping")
    return ScenarioConfig.model_validate(raw)


def parse_start_time(value: str) -> datetime:
    """Parse an ISO timestamp or the special value 'now'."""

    if value.strip().lower() == "now":
        return datetime.now(UTC).replace(microsecond=0)
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("--start must include a timezone offset (or be 'now')")
    return parsed.astimezone(UTC)


__all__ = [
    "DEFAULT_SCENARIO_PATH",
    "ActivityTierConfig",
    "CheaterConfig",
    "DeliveryConfig",
    "GameplayConfig",
    "IncidentConfig",
    "LifetimeSegmentConfig",
    "MatchmakingConfig",
    "ModeConfig",
    "PlatformConfig",
    "PopulationConfig",
    "PurchaseConfig",
    "RegionConfig",
    "ReportsConfig",
    "ScenarioConfig",
    "ServerMetricsConfig",
    "SessionConfig",
    "SkuConfig",
    "WeightedItem",
    "load_config",
    "parse_start_time",
]
