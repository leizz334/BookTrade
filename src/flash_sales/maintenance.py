"""Pause acceptance, preserve recoverable requests, then close or rebuild from PostgreSQL."""

from uuid import UUID

from redis.asyncio import Redis
from sqlalchemy import func, text, update
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth.dependencies import require_owner_or_admin
from src.db.models import FlashActivity, FlashActivityStatus, FlashRequest, Listing, User
from src.errors import IdempotencyConflict

from .inventory import lock_activity, settle_closed_stock
from .runtime import SaleKeys, decode
from .service import ActivityConflict, ActivityNotFound, FlashSaleService


async def authorize(session: AsyncSession, activity: FlashActivity, actor: User) -> UUID:
    seller = (await session.exec(select(Listing.seller_uid).where(Listing.uid == activity.listing_uid))).one()
    require_owner_or_admin(actor, seller)
    return seller


async def audit(session: AsyncSession, uid: UUID, actor: User) -> dict:
    activity = await session.get(FlashActivity, uid)
    if not activity:
        raise ActivityNotFound()
    await authorize(session, activity, actor)
    return await differences(session, uid)


async def differences(session: AsyncSession, uid: UUID) -> dict:
    sql = text("""
        SELECT a.quota - a.available - a.reserved - a.sold - a.returned AS quota_difference,
               a.reserved - (SELECT count(*) FROM orders WHERE flash_activity_uid=a.uid
                              AND status='PENDING_PAYMENT') AS reserved_difference,
               a.sold - (SELECT count(*) FROM orders WHERE flash_activity_uid=a.uid
                          AND status='PAID') AS sold_difference,
               l.flash_stock - (SELECT coalesce(sum(CAST(x.available AS bigint) + x.reserved),0)
                                 FROM flash_activities x WHERE x.listing_uid=l.uid) AS listing_difference
          FROM flash_activities a JOIN listings l ON l.uid=a.listing_uid WHERE a.uid=:uid
    """)
    conn = await session.connection()
    return dict((await conn.execute(sql, {"uid": uid})).mappings().one())


async def terminate_known(session: AsyncSession, redis: Redis, keys: SaleKeys, reason: str) -> None:
    seen = set()

    async def terminate(raw):
        try:
            purchase = decode(raw)
            if (purchase.activity_uid, purchase.generation) != (keys.activity, keys.generation):
                return
        except (KeyError, TypeError, ValueError):
            return  # Missing or corrupt evidence cannot establish a confirmed operation.
        if purchase.uid in seen:
            return
        try:
            await FlashSaleService().finalize(session, purchase, terminate=reason)
            await session.commit()
        except IdempotencyConflict:
            await session.rollback()  # Preserve the already committed identity/outcome.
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


async def maintain(
    session: AsyncSession, redis: Redis, uid: UUID, actor: User, *, close: bool, generation: int | None = None,
) -> FlashActivity:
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
            return activity  # Retry after a committed rebuild whose response was lost.
        if activity.generation != generation:
            raise ActivityConflict()
        now = (await session.exec(select(func.clock_timestamp()))).one()
        if activity.status not in (FlashActivityStatus.ACTIVE, FlashActivityStatus.PAUSED) or activity.ends_at <= now:
            raise ActivityConflict()
    generation = activity.generation
    activity.status = phase
    mode = activity.admission_mode
    await session.commit()  # Pause even if Redis is unreachable; this operation can be retried.

    keys = SaleKeys(uid, generation)
    reason = "activity_closed" if close else "generation_reset"
    if mode == "REDIS":
        await keys.fence(redis)
        await terminate_known(session, redis, keys, reason)

    activity = await lock_activity(session, uid)
    if close and activity.status == FlashActivityStatus.CLOSED:
        return activity
    if (activity.status, activity.generation) != (phase, generation):
        raise ActivityConflict()
    # PG PROCESSING may survive even when its Redis record was lost. Decide under the same lock as the consumer.
    table = FlashRequest.__table__
    await (await session.connection()).execute(update(table).where(
        table.c.activity_uid == uid, table.c.generation == generation, table.c.status == "PROCESSING",
    ).values(status="FAILED", failure_code=reason))
    if any((await differences(session, uid)).values()):
        raise ActivityConflict()
    if close:
        await settle_closed_stock(session, activity)
    else:
        activity.generation += 1
        await SaleKeys(uid, activity.generation).warm(redis, activity, seller)
        activity.status = FlashActivityStatus.ACTIVE
    await session.commit()
    return activity
