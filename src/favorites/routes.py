from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Response
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth.dependencies import RoleChecker, get_current_user
from src.db.main import get_session
from src.db.models import User

from .schemas import FavoritePage
from .service import FavoriteService

favorite_router = APIRouter(dependencies=[Depends(RoleChecker(["user", "admin"]))])
service = FavoriteService()
Session = Annotated[AsyncSession, Depends(get_session)]
Actor = Annotated[User, Depends(get_current_user)]


@favorite_router.get("/", response_model=FavoritePage)
async def favorites(
    session: Session, actor: Actor, response: Response,
    page: Annotated[int, Query(ge=1, le=10_000)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
):
    response.headers["Cache-Control"] = "no-store"
    return await service.page(session, actor.uid, page, page_size)


@favorite_router.put("/{book_uid}", status_code=204)
async def add_favorite(book_uid: UUID, session: Session, actor: Actor):
    await service.add(session, actor.uid, book_uid)


@favorite_router.delete("/{book_uid}", status_code=204)
async def remove_favorite(book_uid: UUID, session: Session, actor: Actor):
    await service.remove(session, actor.uid, book_uid)
