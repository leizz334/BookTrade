from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth.dependencies import RoleChecker, get_current_user
from src.db.main import get_session
from src.db.models import User

from .schemas import FlashActivityCreate, FlashActivityPage, FlashActivityView
from .service import ActivityConflict, ActivityNotFound, FlashSaleService

flash_router = APIRouter()
service = FlashSaleService()
Session = Annotated[AsyncSession, Depends(get_session)]
Actor = Annotated[User, Depends(get_current_user)]
roles = Depends(RoleChecker(["user", "admin"]))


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
