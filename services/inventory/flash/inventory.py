"""Flash sale inventory locking and stock settlement helpers inside inventory_db."""

from __future__ import annotations

from uuid import UUID

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from ..models import FlashActivityStatus, InventoryFlashActivity, InventoryListing


async def lock_activity(session: AsyncSession, uid: UUID) -> InventoryFlashActivity | None:
    query = select(InventoryFlashActivity).where(InventoryFlashActivity.uid == uid).with_for_update(key_share=True)
    return (await session.execute(query.execution_options(populate_existing=True))).scalar_one_or_none()


async def move_outstanding_stock(
    session: AsyncSession, listing_uid: UUID, amount: int, *, return_stock: bool
) -> None:
    if not amount:
        return
    table = InventoryListing.__table__
    changes = {"flash_stock": table.c.flash_stock - amount, "update_at": func.clock_timestamp()}
    if return_stock:
        changes["stock"] = table.c.stock + amount
    query = update(table).where(table.c.uid == listing_uid, table.c.flash_stock >= amount).values(**changes)
    result = await (await session.connection()).execute(query)
    if result.rowcount != 1:
        raise RuntimeError("Flash allocation does not match listing inventory")


async def settle_closed_stock(session: AsyncSession, activity: InventoryFlashActivity) -> None:
    if activity.status == FlashActivityStatus.CLOSED:
        return
    if activity.status != FlashActivityStatus.CLOSING:
        raise RuntimeError("Activity must stop accepting orders before closing")
    await move_outstanding_stock(session, activity.listing_uid, activity.available, return_stock=True)
    activity.returned += activity.available
    activity.available = 0
    activity.status = FlashActivityStatus.CLOSED
