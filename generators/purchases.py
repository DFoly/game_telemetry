"""Deterministic in-session purchases and delayed refunds."""

from __future__ import annotations

from datetime import datetime, timedelta
from functools import partial
from typing import TYPE_CHECKING, Any

from .config import PurchaseConfig, WeightedItem
from .contracts import PurchasePayload, RefundPayload, stable_uuid
from .randomness import probabilities, rng_for
from .world import World

if TYPE_CHECKING:
    from .world import ActiveSession


def _weighted_name(rng: Any, items: list[WeightedItem]) -> str:
    weights = probabilities([item.weight for item in items])
    return items[int(rng.choice(len(items), p=weights))].name


def _choose_sku(world: World, rng: Any) -> Any:
    skus = world.config.purchases.skus
    weights = probabilities([sku.weight for sku in skus])
    return skus[int(rng.choice(len(skus), p=weights))]


def schedule_session_purchases(
    world: World,
    session: ActiveSession,
    start: datetime,
    end: datetime,
) -> None:
    """Plan zero or more purchase callbacks during an active session."""

    config: PurchaseConfig = world.config.purchases
    if not config.enabled:
        return
    player = world.dims.players[session.player_id]
    truth = world.dims.hidden_truth[session.player_id]
    rng = rng_for(world.config.seed, "purchase_plan", session.session_id)
    multiplier = config.plan_multipliers.get(player.plan, 1.0)
    multiplier *= config.activity_multipliers.get(truth.activity_tier, 1.0)
    probability = min(1.0, config.session_purchase_probability * multiplier)

    count = 0
    while count < config.max_purchases_per_session and float(rng.random()) < probability:
        count += 1
    if count == 0:
        return

    duration = max(0.001, (end - start).total_seconds())
    max_offset = max(
        0.001, duration - min(1.0, max(0.001, duration * 0.01))
    )
    offsets = sorted(float(rng.uniform(0.0, max_offset)) for _ in range(count))
    for index, offset in enumerate(offsets):
        at = start + timedelta(seconds=offset)
        if at >= end or at >= world.run_end:
            continue
        world.schedule(at, partial(_emit_purchase, world, session.session_id, index))


def _emit_purchase(world: World, session_id: str, index: int) -> None:
    session = world.active_sessions.get(session_id)
    if session is None or world.now >= session.planned_end:
        return
    config = world.config.purchases
    rng = rng_for(world.config.seed, "purchase", session_id, index)
    sku = _choose_sku(world, rng)
    payment_method = _weighted_name(rng, config.payment_methods)
    amount_cents = int(
        rng.integers(sku.min_price_cents, sku.max_price_cents + 1)
    )
    currency = config.currency_by_region.get(
        session.ip_region, config.default_currency
    )
    transaction_id = stable_uuid(
        "purchase_transaction", world.config.seed, session_id, index
    )
    payload = PurchasePayload(
        player_id=session.player_id,
        session_id=session.session_id,
        transaction_id=transaction_id,
        sku=sku.sku,
        product_type=sku.product_type,
        quantity=1,
        amount_cents=amount_cents,
        currency=currency,
        region=session.ip_region,
        platform=session.platform,
        payment_method=payment_method,
    )
    world.emit_purchase_event(
        event_type="purchase",
        natural_key=f"{transaction_id}:purchase",
        event_time=world.now,
        payload=payload,
    )

    if float(rng.random()) >= config.refund_probability:
        return
    delay_minutes = float(
        rng.uniform(
            config.refund_delay_min_minutes,
            config.refund_delay_max_minutes,
        )
    )
    refund_at = world.now + timedelta(minutes=delay_minutes)
    if refund_at >= world.run_end:
        return
    reason = _weighted_name(rng, config.refund_reasons)
    world.schedule(
        refund_at,
        partial(_emit_refund, world, payload, reason),
    )


def _emit_refund(
    world: World,
    purchase: PurchasePayload,
    reason: str,
) -> None:
    payload = RefundPayload(
        **purchase.model_dump(exclude={"payment_method"}),
        reason=reason,
    )
    world.emit_purchase_event(
        event_type="refund",
        natural_key=f"{purchase.transaction_id}:refund",
        event_time=world.now,
        payload=payload,
    )
