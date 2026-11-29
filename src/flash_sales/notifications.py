from uuid import UUID

from sqlmodel import select

from src.db.models import FlashActivity, FlashActivityStatus
from src.outbox.service import Sessions

from .runtime import SaleKeys, redis_client


async def return_cancelled_stock(sessions: Sessions, payload: dict) -> None:
    uid, generation = UUID(payload["activity_uid"]), payload["generation"]
    async with sessions() as session:
        current = (await session.exec(select(FlashActivity.uid).where(
            FlashActivity.uid == uid, FlashActivity.generation == generation,
            FlashActivity.status == FlashActivityStatus.ACTIVE,
        ))).one_or_none()
    if current is None:
        return  # Pause/rebuild incorporates PG's available stock; never write into a new generation.
    async with redis_client() as redis:
        await SaleKeys(uid, generation).restore_cancelled(redis, UUID(payload["order_uid"]), payload["quantity"])
