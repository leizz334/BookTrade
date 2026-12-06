"""Local Outbox handler returning cancelled/rejected open-activity flash stock back to Redis."""

from __future__ import annotations

from uuid import UUID

from sqlalchemy import select

from ..models import FlashActivityStatus, InventoryFlashActivity
from ..outbox import Sessions
from .runtime import SaleKeys, redis_client


async def return_cancelled_stock(sessions: Sessions, payload: dict) -> None:
    uid, generation = UUID(payload["activity_uid"]), int(payload["generation"])
    async with sessions() as session:
        current = (
            await session.execute(
                select(InventoryFlashActivity.uid).where(
                    InventoryFlashActivity.uid == uid,
                    InventoryFlashActivity.generation == generation,
                    InventoryFlashActivity.status == FlashActivityStatus.ACTIVE,
                )
            )
        ).scalar_one_or_none()
    if current is None:
        return
    async with redis_client(max_connections=8) as redis:
        await SaleKeys(uid, generation).restore_cancelled(redis, UUID(payload["order_uid"]), int(payload["quantity"]))
