"""Internal service-to-service endpoints for Auth Service (/internal/v1/auth/*)."""

from uuid import UUID

from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from bt_common.errors import UserNotFound
from bt_common.internal_auth import require_internal_service

from .config import get_settings
from .db import get_session
from .schemas import InternalUserStatusModel
from .service import AuthService

internal_auth_router = APIRouter(prefix="/internal/v1/auth", include_in_schema=False)
auth_service = AuthService()
INTERNAL_CALLERS = {"catalog", "compat", "trade", "inventory", "order", "auth"}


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
