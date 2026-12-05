"""Flash sale activation, Redis Lua admission, and PG_TEST control path for Trade Service."""

from __future__ import annotations

from uuid import UUID

from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from bt_common.auth_verify import AuthenticatedActor
from bt_common.errors import IdempotencyConflict
from bt_common.telemetry import emit, trace_id_var

from ..listings_service import ListingService
from ..models import FlashActivityStatus, TradeFlashActivity, TradeFlashRequest, TradeListing, TradeOrder
from ..schemas import FlashPurchase, FlashResult
from .inventory import lock_activity
from .runtime import FlashUnavailable, SaleKeys
from .service import (
    ActivityConflict,
    ActivityNotFound,
    FlashSaleService,
    Purchase,
    fingerprint,
    operation_uid,
    result_from_row,
)


async def manage(
    session: AsyncSession, uid: UUID, actor: AuthenticatedActor
) -> tuple[TradeFlashActivity, TradeListing]:
    activity = await lock_activity(session, uid)
    if activity is None:
        raise ActivityNotFound()
    listing = await ListingService().lock_listing_for_management(activity.listing_uid, session, actor=actor)
    return activity, listing


async def activate(
    session: AsyncSession, redis: Redis, uid: UUID, actor: AuthenticatedActor
) -> TradeFlashActivity:
    activity, listing = await manage(session, uid, actor)
    if activity.status == FlashActivityStatus.ACTIVE:
        return activity
    now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
    if activity.status != FlashActivityStatus.READY or activity.ends_at <= now:
        raise ActivityConflict()
    if activity.admission_mode == "REDIS":
        await SaleKeys(uid, activity.generation).warm(redis, activity, listing.seller_uid)
    activity.status = FlashActivityStatus.ACTIVE
    await session.commit()
    await session.refresh(activity)
    return activity


async def submit(
    session: AsyncSession,
    redis: Redis,
    uid: UUID,
    actor: AuthenticatedActor,
    key: str,
    data: FlashPurchase,
    generation: int,
) -> FlashResult:
    actor_uid = actor.uid
    request_uid = operation_uid(uid, actor_uid, key)
    activity_query = select(
        TradeFlashActivity.status,
        TradeFlashActivity.generation,
        func.clock_timestamp(),
        TradeFlashActivity.admission_mode,
    ).where(TradeFlashActivity.uid == uid)
    activity = (await session.execute(activity_query)).one_or_none()
    if activity is None:
        raise ActivityNotFound()
    if activity.admission_mode != "REDIS":
        raise ActivityConflict()
    purchase = Purchase(
        uid,
        actor_uid,
        request_uid,
        fingerprint(data),
        activity.generation,
        data.expected_price_cents,
        activity[2],
        trace_id_var.get(),
    )
    prior = await session.get(TradeFlashRequest, request_uid)
    if prior is not None:
        if not purchase.matches(prior):
            raise IdempotencyConflict()
        return result_from_row(prior)
    await session.rollback()
    if generation != activity.generation or activity.status in ("PAUSED", "CLOSING", "CLOSED"):
        return FlashResult(request_id=purchase.public_id, status="UNKNOWN")
    if activity.status != FlashActivityStatus.ACTIVE:
        return FlashResult(request_id=purchase.public_id, status="FAILED", failure_code="not_open")
    if generation > 1:
        prior_order = (
            await session.execute(
                select(TradeOrder.uid).where(
                    TradeOrder.flash_activity_uid == uid,
                    TradeOrder.buyer_uid == actor_uid,
                )
            )
        ).scalar_one_or_none()
        await session.rollback()
        if prior_order is not None:
            return FlashResult(request_id=purchase.public_id, status="FAILED", failure_code="buyer_limit")
    try:
        verdict = await SaleKeys(uid, activity.generation).admit(redis, purchase)
    except RedisError:
        verdict = "UNAVAILABLE"
    if verdict == "UNAVAILABLE":
        table = TradeFlashActivity.__table__
        await (await session.connection()).execute(
            update(table)
            .where(table.c.uid == uid, table.c.generation == generation, table.c.status == "ACTIVE")
            .values(status="PAUSED")
        )
        await session.commit()
        raise FlashUnavailable()
    if verdict == "CONFLICT":
        raise IdempotencyConflict()
    if verdict in ("QUEUED", "PROCESSING"):
        return FlashResult(request_id=purchase.public_id, status=verdict)
    if verdict in ("SUCCEEDED", "FAILED"):
        prior = await session.get(TradeFlashRequest, request_uid, populate_existing=True)
        if prior is not None and purchase.matches(prior):
            return result_from_row(prior)
        raise FlashUnavailable()
    reason = {
        "NOT_OPEN": "not_open",
        "SELF": "self_purchase",
        "LIMIT": "buyer_limit",
        "SOLD_OUT": "sold_out",
    }.get(verdict)
    if not reason:
        raise FlashUnavailable()
    return FlashResult(request_id=purchase.public_id, status="FAILED", failure_code=reason)


async def submit_pg(
    session: AsyncSession,
    uid: UUID,
    actor: AuthenticatedActor,
    key: str,
    data: FlashPurchase,
    generation: int,
) -> FlashResult:
    activity = await lock_activity(session, uid)
    if activity is None:
        raise ActivityNotFound()
    if activity.admission_mode != "PG_TEST":
        raise ActivityConflict()
    request_uid = operation_uid(uid, actor.uid, key)
    now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
    purchase = Purchase(uid, actor.uid, request_uid, fingerprint(data), generation, data.expected_price_cents, now)
    prior = await session.get(TradeFlashRequest, request_uid)
    if prior is not None:
        if not purchase.matches(prior):
            raise IdempotencyConflict()
        return result_from_row(prior)
    if generation != activity.generation:
        return FlashResult(request_id=purchase.public_id, status="UNKNOWN")
    row = await FlashSaleService().finalize(session, purchase, mode="PG_TEST")
    result = result_from_row(row)
    await session.commit()
    if order_uid := session.info.pop("flash_order_committed", None):
        emit("order.committed", service="trade", order_id=order_uid, lane="flash_pg_test")
    return result
