import json
from uuid import UUID

from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlmodel.ext.asyncio.session import AsyncSession

from src.db.models import FlashActivity, FlashRequest, User

from .runtime import SaleKeys
from .schemas import FlashResult
from .service import result_from_row


async def lookup(session: AsyncSession, redis: Redis, activity_uid: UUID, uid: UUID, actor: User) -> FlashResult:
    actor_uid, admin = str(actor.uid), actor.role == "admin"
    unknown = FlashResult(request_id=f"{activity_uid}.{uid}", status="UNKNOWN")
    row = await session.get(FlashRequest, uid)
    if row is not None:
        if row.activity_uid == activity_uid and (admin or str(row.buyer_uid) == actor_uid):
            return result_from_row(row)
        return unknown  # Same result as missing: an opaque ID is not proof of ownership.
    activity = await session.get(FlashActivity, activity_uid)
    if activity is None or activity.status != "ACTIVE":
        return unknown
    generation = activity.generation
    await session.rollback()
    try:
        raw = await redis.hget(SaleKeys(activity_uid, generation).ledger, f"r:{uid}")
        value = json.loads(raw) if raw else {}
        if (admin or value.get("buyer") == actor_uid) and value.get("status") in ("QUEUED", "PROCESSING"):
            return FlashResult(request_id=unknown.request_id, status=value["status"])
    except (RedisError, ValueError, AttributeError):
        pass
    return unknown
