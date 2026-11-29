from datetime import datetime
from uuid import UUID

from sqlalchemy import func, update
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from src.db.models import FlashActivity, FlashActivityStatus, Listing, OrderItem
from src.outbox.service import enqueue

RETURN_FLASH_STOCK = "flash.stock.return"


async def lock_activity(session: AsyncSession, uid: UUID) -> FlashActivity | None:
    # FOR NO KEY UPDATE: serialize stock writers without blocking foreign-key checks.
    query = select(FlashActivity).where(FlashActivity.uid == uid).with_for_update(key_share=True)
    return (await session.exec(query.execution_options(populate_existing=True))).one_or_none()


async def move_outstanding_stock(
    session: AsyncSession, listing_uid: UUID, amount: int, *, return_stock: bool,
) -> None:
    if not amount:
        return
    table = Listing.__table__
    changes = {"flash_stock": table.c.flash_stock - amount, "update_at": func.clock_timestamp()}
    if return_stock:
        changes["stock"] = table.c.stock + amount
    query = update(table).where(table.c.uid == listing_uid, table.c.flash_stock >= amount).values(**changes)
    result = await (await session.connection()).execute(query)
    if result.rowcount != 1:
        raise RuntimeError("Flash allocation does not match listing inventory")


async def settle_flash_reservation(
    session: AsyncSession, activity_uid: UUID, item: OrderItem, *, return_stock: bool,
) -> datetime:
    activity = await lock_activity(session, activity_uid)
    if activity is None or activity.listing_uid != item.listing_uid or activity.reserved < item.quantity:
        raise RuntimeError("Flash order does not match the activity reservation")
    activity.reserved -= item.quantity
    if not return_stock:
        activity.sold += item.quantity
        await move_outstanding_stock(session, item.listing_uid, item.quantity, return_stock=False)
    elif activity.status in (FlashActivityStatus.CLOSING, FlashActivityStatus.CLOSED):
        activity.returned += item.quantity
        await move_outstanding_stock(session, item.listing_uid, item.quantity, return_stock=True)
    else:
        activity.available += item.quantity
        if activity.status == FlashActivityStatus.ACTIVE and activity.admission_mode == "REDIS":
            enqueue(session, RETURN_FLASH_STOCK, {
                "activity_uid": str(activity.uid), "generation": activity.generation,
                "order_uid": str(item.order_uid), "quantity": item.quantity,
            })
    return (await session.exec(select(func.clock_timestamp()))).one()


async def settle_closed_stock(session: AsyncSession, activity: FlashActivity) -> None:
    """Caller holds the activity lock and has fenced/terminated in-flight purchases."""
    if activity.status == FlashActivityStatus.CLOSED:
        return
    if activity.status != FlashActivityStatus.CLOSING:
        raise RuntimeError("Activity must stop accepting orders before closing")
    await move_outstanding_stock(session, activity.listing_uid, activity.available, return_stock=True)
    activity.returned += activity.available
    activity.available = 0
    activity.status = FlashActivityStatus.CLOSED
