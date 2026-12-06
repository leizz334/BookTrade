"""Flash sale fence, recovery, close settlement, and conservation reconciliation inside inventory_db."""

from __future__ import annotations

import asyncio
from uuid import UUID

from redis.asyncio import Redis
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from bt_common.auth_verify import AuthenticatedActor, require_owner_or_admin
from bt_common.errors import IdempotencyConflict
from bt_common.http_client import InternalClientError, InternalHTTPClient, TimeoutProfile

from ..models import (
    FlashActivityStatus,
    FlashRequestStatus,
    InventoryFlashActivity,
    InventoryFlashRequest,
    InventoryListing,
)
from .inventory import lock_activity, settle_closed_stock
from .runtime import FlashUnavailable, SaleKeys, decode
from .service import ActivityConflict, ActivityNotFound, FlashSaleService


async def authorize(session: AsyncSession, activity: InventoryFlashActivity, actor: AuthenticatedActor) -> UUID:
    seller = (
        await session.execute(select(InventoryListing.seller_uid).where(InventoryListing.uid == activity.listing_uid))
    ).scalar_one()
    require_owner_or_admin(actor, seller)
    return seller


async def audit(
    session: AsyncSession,
    uid: UUID,
    actor: AuthenticatedActor,
    *,
    order_client: InternalHTTPClient | None = None,
) -> dict[str, int]:
    activity = await session.get(InventoryFlashActivity, uid)
    if not activity:
        raise ActivityNotFound()
    await authorize(session, activity, actor)
    diffs = await differences(session, uid)
    if order_client is not None:
        try:
            resp = await order_client.get(
                f"/internal/v1/flash-activities/{uid}/counts",
                timeout=TimeoutProfile(connect=0.3, read=1.5, write=0.5, pool=0.5),
                retries=1,
            )
            if resp.status_code == 200:
                counts = resp.json()
                diffs["order_pending_difference"] = int(activity.reserved) - int(counts.get("pending_payment", 0))
                diffs["order_paid_difference"] = int(activity.sold) - int(counts.get("paid", 0))
        except InternalClientError:
            pass
    return diffs


async def differences(session: AsyncSession, uid: UUID) -> dict[str, int]:
    """Local inventory_db conservation equations using inventory_reservations (zero cross-DB SQL)."""
    sql = text("""
        SELECT a.quota - a.available - a.reserved - a.sold - a.returned AS quota_difference,
               a.reserved - (SELECT coalesce(sum(r.quantity), 0) FROM inventory_reservations r
                              WHERE r.activity_uid = a.uid AND r.status = 'RESERVED') AS reserved_difference,
               a.sold - (SELECT coalesce(sum(r.quantity), 0) FROM inventory_reservations r
                          WHERE r.activity_uid = a.uid AND r.status = 'COMMITTED') AS sold_difference,
               l.flash_stock - (SELECT coalesce(sum(CAST(x.available AS bigint) + x.reserved), 0)
                                 FROM flash_activities x WHERE x.listing_uid = l.uid) AS listing_difference
          FROM flash_activities a JOIN listings l ON l.uid = a.listing_uid WHERE a.uid = :uid
    """)
    conn = await session.connection()
    row = (await conn.execute(sql, {"uid": uid})).mappings().one()
    return {k: int(v) for k, v in row.items()}


async def terminate_known(session: AsyncSession, redis: Redis, keys: SaleKeys, reason: str) -> None:
    """Mark Redis-only unreserved requests FAILED without clobbering already-reserved PROCESSING rows."""
    seen: set[UUID] = set()

    async def terminate(raw: str) -> None:
        try:
            purchase = decode(raw)
            if (purchase.activity_uid, purchase.generation) != (keys.activity, keys.generation):
                return
        except (KeyError, TypeError, ValueError):
            return
        if purchase.uid in seen:
            return
        try:
            await FlashSaleService().reserve_flash_request(session, purchase, terminate=reason)
            await session.commit()
        except IdempotencyConflict:
            await session.rollback()
        seen.add(purchase.uid)

    if await redis.type(keys.ledger) == "hash":
        async for _, raw in redis.hscan_iter(keys.ledger, match="r:*", count=100):
            await terminate(raw)
    if await redis.type(keys.stream) == "stream":
        cursor = "-"
        while batch := await redis.xrange(keys.stream, min=cursor, count=100):
            for _, fields in batch:
                if "purchase" in fields:
                    await terminate(fields["purchase"])
            cursor = "(" + batch[-1][0]


async def _wait_for_inflight_processing(
    session: AsyncSession,
    uid: UUID,
    generation: int,
    *,
    wait_seconds: float = 3.0,
) -> int:
    """Wait briefly for in-flight cross-service PROCESSING flash orders to receive Order replies."""
    loops = max(1, int(wait_seconds / 0.15))
    for i in range(loops):
        count = int(
            (
                await session.execute(
                    select(func.count())
                    .select_from(InventoryFlashRequest)
                    .where(
                        InventoryFlashRequest.activity_uid == uid,
                        InventoryFlashRequest.generation == generation,
                        InventoryFlashRequest.status == FlashRequestStatus.PROCESSING,
                    )
                )
            ).scalar_one()
        )
        await session.rollback()
        if count == 0:
            return 0
        if i + 1 < loops:
            await asyncio.sleep(0.15)
    return count


async def _reconcile_processing_with_order(
    session: AsyncSession,
    uid: UUID,
    generation: int,
    order_client: InternalHTTPClient,
) -> int:
    """Best-effort self-heal for PROCESSING flash requests whose Order creation reply was lost."""
    rows = (
        await session.execute(
            select(InventoryFlashRequest.uid).where(
                InventoryFlashRequest.activity_uid == uid,
                InventoryFlashRequest.generation == generation,
                InventoryFlashRequest.status == FlashRequestStatus.PROCESSING,
            )
        )
    ).scalars().all()
    await session.rollback()
    healed = 0
    for req_uid in rows:
        try:
            resp = await order_client.get(
                f"/internal/v1/orders/{req_uid}/summary",
                timeout=TimeoutProfile(connect=0.3, read=1.0, write=0.5, pool=0.5),
                retries=1,
            )
        except InternalClientError:
            continue
        if resp.status_code == 200 and resp.json().get("order_status") is not None:
            locked = (
                await session.execute(
                    select(InventoryFlashRequest)
                    .where(
                        InventoryFlashRequest.uid == req_uid,
                        InventoryFlashRequest.status == FlashRequestStatus.PROCESSING,
                    )
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if locked is not None:
                locked.status = FlashRequestStatus.SUCCEEDED
                locked.order_uid = req_uid
                locked.failure_code = None
                await session.commit()
                healed += 1
            else:
                await session.rollback()
    return healed


async def maintain(
    session: AsyncSession,
    redis: Redis,
    uid: UUID,
    actor: AuthenticatedActor,
    *,
    close: bool,
    generation: int | None = None,
    inflight_wait_seconds: float = 3.0,
    order_client: InternalHTTPClient | None = None,
) -> InventoryFlashActivity:
    activity = await lock_activity(session, uid)
    if activity is None:
        raise ActivityNotFound()
    seller = await authorize(session, activity, actor)
    if close and activity.status == FlashActivityStatus.CLOSED:
        return activity
    phase = FlashActivityStatus.CLOSING if close else FlashActivityStatus.PAUSED
    if not close:
        if generation is None or activity.admission_mode != "REDIS":
            raise ActivityConflict()
        if activity.status == FlashActivityStatus.ACTIVE and activity.generation == generation + 1:
            return activity
        if activity.generation != generation:
            raise ActivityConflict()
        now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
        if activity.status not in (FlashActivityStatus.ACTIVE, FlashActivityStatus.PAUSED) or activity.ends_at <= now:
            raise ActivityConflict()
    generation = activity.generation
    activity.status = phase
    mode = activity.admission_mode
    await session.commit()

    keys = SaleKeys(uid, generation)
    reason = "activity_closed" if close else "generation_reset"
    if mode == "REDIS":
        await keys.fence(redis)
        await terminate_known(session, redis, keys, reason)

    # NEVER settle CLOSED or bump generation while cross-service PROCESSING orders are still unresolved!
    remaining = await _wait_for_inflight_processing(session, uid, generation, wait_seconds=inflight_wait_seconds)
    if remaining > 0 and order_client is not None:
        healed = await _reconcile_processing_with_order(session, uid, generation, order_client)
        if healed:
            remaining = await _wait_for_inflight_processing(session, uid, generation, wait_seconds=0.3)
    if remaining > 0:
        raise FlashUnavailable(f"{remaining} in-flight flash requests still awaiting Order confirmation")

    activity = await lock_activity(session, uid)
    if close and activity.status == FlashActivityStatus.CLOSED:
        return activity
    if (activity.status, activity.generation) != (phase, generation):
        raise ActivityConflict()

    still_processing = int(
        (
            await session.execute(
                select(func.count())
                .select_from(InventoryFlashRequest)
                .where(
                    InventoryFlashRequest.activity_uid == uid,
                    InventoryFlashRequest.generation == generation,
                    InventoryFlashRequest.status == FlashRequestStatus.PROCESSING,
                )
            )
        ).scalar_one()
    )
    if still_processing > 0:
        await session.rollback()
        raise FlashUnavailable(f"{still_processing} in-flight flash requests still awaiting Order confirmation")

    if any((await differences(session, uid)).values()):
        raise ActivityConflict()
    if close:
        await settle_closed_stock(session, activity)
    else:
        activity.generation += 1
        await SaleKeys(uid, activity.generation).warm(redis, activity, seller)
        activity.status = FlashActivityStatus.ACTIVE
    await session.commit()
    await session.refresh(activity)
    return activity
