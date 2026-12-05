"""Internal service-to-service endpoints for Auth Service (/internal/v1/auth/*)."""

from uuid import UUID

from fastapi import APIRouter, Depends, Query
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from bt_common.errors import UserNotFound
from bt_common.internal_auth import require_internal_service

from .config import get_settings
from .db import get_session
from .models import AuthUser
from .schemas import InternalUserStatusModel
from .service import AuthService

internal_auth_router = APIRouter(prefix="/internal/v1/auth", include_in_schema=False)
auth_service = AuthService()
INTERNAL_CALLERS = {"catalog", "compat", "trade", "inventory", "order", "auth"}


@internal_auth_router.get("/users")
async def list_user_snapshots(
    after_uid: UUID | None = None,
    limit: int = Query(default=200, ge=1, le=500),
    _caller: str = require_internal_service(lambda: get_settings().INTERNAL_SERVICE_SECRET, allowed_services=INTERNAL_CALLERS),
    session: AsyncSession = Depends(get_session),
):
    """Cursor-paginated authoritative user snapshot for seller_projection rebuild & reconciliation."""
    stmt = select(AuthUser).order_by(AuthUser.uid.asc()).limit(limit + 1)
    if after_uid is not None:
        stmt = stmt.where(AuthUser.uid > after_uid)
    rows = (await session.execute(stmt)).scalars().all()
    has_next = len(rows) > limit
    page = rows[:limit]
    return {
        "items": [InternalUserStatusModel.model_validate(u).model_dump(mode="json") for u in page],
        "next_after_uid": str(page[-1].uid) if has_next and page else None,
    }


@internal_auth_router.get("/users/{user_uid}/status", response_model=InternalUserStatusModel)
async def get_user_status(
    user_uid: UUID,
    _caller: str = require_internal_service(lambda: get_settings().INTERNAL_SERVICE_SECRET, allowed_services=INTERNAL_CALLERS),
    session: AsyncSession = Depends(get_session),
):
    user = await auth_service.get_user_by_uid(user_uid, session)
    if user is None:
        raise UserNotFound()
    return InternalUserStatusModel.model_validate(user)
