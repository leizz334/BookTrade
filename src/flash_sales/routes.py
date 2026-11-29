from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Response
from redis.exceptions import RedisError
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth.dependencies import RoleChecker, get_current_user
from src.db.main import get_session
from src.db.models import User
from src.orders.routes import IdempotencyKey

from .admission import activate, submit
from .runtime import FlashUnavailable, isolated_mode, redis_client
from .schemas import FlashActivityCreate, FlashActivityPage, FlashActivityView, FlashPurchase, FlashResult
from .service import ActivityConflict, ActivityNotFound, FlashSaleService, operation_uid

flash_router = APIRouter()
service = FlashSaleService()
Session = Annotated[AsyncSession, Depends(get_session)]
Actor = Annotated[User, Depends(get_current_user)]
roles = Depends(RoleChecker(["user", "admin"]))


def require_test_mode() -> None:
    if not isolated_mode():
        raise HTTPException(404, "Flash admission is disabled")


@flash_router.post("/", response_model=FlashActivityView, status_code=201, dependencies=[roles])
async def create_activity(data: FlashActivityCreate, session: Session, actor: Actor):
    try:
        return await service.create(data, session, actor=actor)
    except ActivityConflict:
        raise HTTPException(409, "Activity window has ended") from None


@flash_router.get("/", response_model=FlashActivityPage)
async def list_activities(
    session: Session,
    page: Annotated[int, Query(ge=1, le=10_000)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
):
    rows = await service.page(session, page, page_size)
    return {"items": rows[:page_size], "has_next": len(rows) > page_size}


@flash_router.get("/{activity_uid}", response_model=FlashActivityView)
async def get_activity(activity_uid: UUID, session: Session):
    try:
        return await service.get(activity_uid, session)
    except ActivityNotFound:
        raise HTTPException(404, "Activity not found") from None


@flash_router.post("/{activity_uid}/activate", response_model=FlashActivityView, dependencies=[roles])
async def activate_activity(activity_uid: UUID, session: Session, actor: Actor):
    require_test_mode()
    try:
        async with redis_client() as redis:
            return await activate(session, redis, activity_uid, actor)
    except ActivityNotFound:
        raise HTTPException(404, "Activity not found") from None
    except ActivityConflict:
        raise HTTPException(409, "Activity cannot be activated") from None
    except (RedisError, FlashUnavailable):
        raise HTTPException(503, "Flash admission unavailable") from None


@flash_router.post(
    "/{activity_uid}/purchase", response_model=FlashResult, status_code=202, dependencies=[roles],
    responses={200: {"model": FlashResult}, 409: {"model": FlashResult}, 503: {"model": FlashResult}},
)
async def purchase_activity(
    activity_uid: UUID, data: FlashPurchase, key: IdempotencyKey, response: Response, session: Session, actor: Actor,
):
    require_test_mode()
    uid = operation_uid(activity_uid, actor.uid, key)
    try:
        async with redis_client() as redis:
            result = await submit(session, redis, activity_uid, actor, key, data)
    except ActivityNotFound:
        raise HTTPException(404, "Activity not found") from None
    except (RedisError, FlashUnavailable):
        result = FlashResult(request_id=f"{activity_uid}.{uid}", status="UNKNOWN")
    response.status_code = {
        "QUEUED": 202, "SUCCEEDED": 200, "FAILED": 409, "UNKNOWN": 503, "PROCESSING": 503,
    }[result.status]
    return result
