"""Flash sale activation and zero-Auth-RPC Redis Lua admission for Inventory Service."""

from __future__ import annotations

from uuid import UUID

from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from bt_common.auth_verify import AuthenticatedActor
from bt_common.errors import IdempotencyConflict
from bt_common.telemetry import BT3_FLASH_ADMISSIONS, trace_id_var, traceparent_var
from bt_common.tracing import annotate_current_span, current_traceparent

from ..listings_service import ListingService
from ..models import (
    FlashActivityStatus,
    FlashRequestStatus,
    InventoryFlashActivity,
    InventoryFlashRequest,
    InventoryListing,
)
from ..schemas import FlashPurchase, FlashResult
from .inventory import lock_activity
from .runtime import FlashUnavailable, SaleKeys
from .service import (
    ActivityConflict,
    ActivityNotFound,
    Purchase,
    buyer_has_flash_claim,
    fingerprint,
    operation_uid,
    result_from_row,
)


async def manage(
    session: AsyncSession, uid: UUID, actor: AuthenticatedActor
) -> tuple[InventoryFlashActivity, InventoryListing]:
    activity = await lock_activity(session, uid)
    if activity is None:
        raise ActivityNotFound()
    listing = await ListingService().lock_listing_for_management(activity.listing_uid, session, actor=actor)
    return activity, listing


async def activate(
    session: AsyncSession, redis: Redis, uid: UUID, actor: AuthenticatedActor
) -> InventoryFlashActivity:
    activity, listing = await manage(session, uid, actor)
    if activity.status == FlashActivityStatus.ACTIVE:
        return activity
    now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
    if activity.status != FlashActivityStatus.READY or activity.ends_at <= now:
        raise ActivityConflict()
    if activity.admission_mode != "REDIS":
        raise ActivityConflict()
    await SaleKeys(uid, activity.generation).warm(redis, activity, listing.seller_uid)
    activity.status = FlashActivityStatus.ACTIVE
    await session.commit()
    await session.refresh(activity)
    return activity


async def submit(
    sessions: async_sessionmaker[AsyncSession],
    redis: Redis,
    uid: UUID,
    actor: AuthenticatedActor,
    key: str,
    data: FlashPurchase,
    generation: int,
) -> FlashResult:
    """High-concurrency flash admission with ZERO Auth HTTP RPC and minimal PG pool hold time."""
    actor_uid = actor.uid
    request_uid = operation_uid(uid, actor_uid, key)
    req_hash = fingerprint(data)

    # Short read-only PG check; connection is returned to pool BEFORE calling Redis Lua.
    async with sessions() as session:
        activity_row = (
            await session.execute(
                select(
                    InventoryFlashActivity.status,
                    InventoryFlashActivity.generation,
                    func.clock_timestamp(),
                    InventoryFlashActivity.admission_mode,
                ).where(InventoryFlashActivity.uid == uid)
            )
        ).one_or_none()
        if activity_row is None:
            raise ActivityNotFound()
        act_status, act_gen, db_now, admission_mode = activity_row
        if admission_mode != "REDIS":
            raise ActivityConflict()

        purchase = Purchase(
            uid,
            actor_uid,
            request_uid,
            req_hash,
            act_gen,
            data.expected_price_cents,
            db_now,
            trace_id_var.get(),
            current_traceparent() or traceparent_var.get(),
        )
        annotate_current_span(
            **{
                "bt3.flash_request_id": str(request_uid),
                "bt3.activity_uid": str(uid),
                "bt3.order_uid": str(request_uid),
            }
        )
        prior = await session.get(InventoryFlashRequest, request_uid)
        if prior is not None:
            if not purchase.matches(prior):
                raise IdempotencyConflict()
            BT3_FLASH_ADMISSIONS.labels("replayed").inc()
            return result_from_row(prior)

        if generation != act_gen or act_status in (
            FlashActivityStatus.PAUSED,
            FlashActivityStatus.CLOSING,
            FlashActivityStatus.CLOSED,
        ):
            BT3_FLASH_ADMISSIONS.labels("unknown").inc()
            return FlashResult(request_id=purchase.public_id, status=FlashRequestStatus.UNKNOWN)
        if act_status != FlashActivityStatus.ACTIVE:
            BT3_FLASH_ADMISSIONS.labels("failed").inc()
            return FlashResult(
                request_id=purchase.public_id,
                status=FlashRequestStatus.FAILED,
                failure_code="not_open",
            )
        if act_gen > 1 and await buyer_has_flash_claim(session, activity_uid=uid, buyer_uid=actor_uid):
            BT3_FLASH_ADMISSIONS.labels("failed").inc()
            return FlashResult(
                request_id=purchase.public_id,
                status=FlashRequestStatus.FAILED,
                failure_code="buyer_limit",
            )

    try:
        verdict = await SaleKeys(uid, act_gen).admit(redis, purchase)
    except RedisError:
        verdict = "UNAVAILABLE"

    if verdict == "UNAVAILABLE":
        async with sessions.begin() as session:
            table = InventoryFlashActivity.__table__
            await (await session.connection()).execute(
                update(table)
                .where(table.c.uid == uid, table.c.generation == generation, table.c.status == "ACTIVE")
                .values(status=FlashActivityStatus.PAUSED)
            )
        BT3_FLASH_ADMISSIONS.labels("unknown").inc()
        raise FlashUnavailable()

    if verdict == "CONFLICT":
        raise IdempotencyConflict()
    if verdict == "PREPARING":
        BT3_FLASH_ADMISSIONS.labels("preparing").inc()
        return FlashResult(request_id=purchase.public_id, status=FlashRequestStatus.PREPARING)
    if verdict in ("QUEUED", "PROCESSING"):
        BT3_FLASH_ADMISSIONS.labels("queued").inc()
        return FlashResult(request_id=purchase.public_id, status=FlashRequestStatus(verdict))
    if verdict in ("SUCCEEDED", "FAILED"):
        async with sessions() as session:
            prior = await session.get(InventoryFlashRequest, request_uid, populate_existing=True)
            if prior is not None and purchase.matches(prior):
                BT3_FLASH_ADMISSIONS.labels("replayed").inc()
                return result_from_row(prior)
        BT3_FLASH_ADMISSIONS.labels("unknown").inc()
        raise FlashUnavailable()
    BT3_FLASH_ADMISSIONS.labels("failed").inc()

    reason = {
        "NOT_OPEN": "not_open",
        "SELF": "self_purchase",
        "LIMIT": "buyer_limit",
        "SOLD_OUT": "sold_out",
    }.get(verdict)
    if not reason:
        raise FlashUnavailable()
    return FlashResult(request_id=purchase.public_id, status=FlashRequestStatus.FAILED, failure_code=reason)
