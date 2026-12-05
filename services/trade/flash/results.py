"""Flash request outcome lookup (PG durable terminal state preferred over Redis ledger)."""

from __future__ import annotations

import json
from uuid import UUID

from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy.ext.asyncio import AsyncSession

from bt_common.auth_verify import AuthenticatedActor

from ..models import TradeFlashActivity, TradeFlashRequest
from ..schemas import FlashResult
from .runtime import SaleKeys
from .service import result_from_row


async def lookup(
    session: AsyncSession, redis: Redis, activity_uid: UUID, uid: UUID, actor: AuthenticatedActor
) -> FlashResult:
    actor_uid, admin = str(actor.uid), actor.role == "admin"
    unknown = FlashResult(request_id=f"{activity_uid}.{uid}", status="UNKNOWN")
    row = await session.get(TradeFlashRequest, uid)
    if row is not None:
        if row.activity_uid == activity_uid and (admin or str(row.buyer_uid) == actor_uid):
            return result_from_row(row)
        return unknown
    activity = await session.get(TradeFlashActivity, activity_uid)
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
