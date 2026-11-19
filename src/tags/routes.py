from uuid import UUID

from fastapi import APIRouter, Depends, status
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth.dependencies import RoleChecker, get_current_user
from src.books.schemas import BookDetailModel
from src.db.main import get_session
from src.db.models import User

from .schemas import TagAddModel, TagCreateModel, TagModel
from .service import TagService

tags_router = APIRouter()
tag_service = TagService()
user_role_checker = Depends(RoleChecker(["user", "admin"]))
admin_role_checker = Depends(RoleChecker(["admin"]))


@tags_router.get("/", response_model=list[TagModel], dependencies=[user_role_checker])
async def get_all_tags(session: AsyncSession = Depends(get_session)):
    return await tag_service.get_tags(session)


@tags_router.post(
    "/", response_model=TagModel, status_code=status.HTTP_201_CREATED, dependencies=[admin_role_checker]
)
async def add_tag(tag_data: TagCreateModel, session: AsyncSession = Depends(get_session)):
    return await tag_service.add_tag(tag_data, session)


@tags_router.post("/book/{book_uid}/tags", response_model=BookDetailModel, dependencies=[user_role_checker])
async def add_tags_to_book(
    book_uid: UUID,
    tag_data: TagAddModel,
    session: AsyncSession = Depends(get_session),
    actor: User = Depends(get_current_user),
):
    return await tag_service.add_tags_to_book(book_uid, tag_data, session, actor=actor)


@tags_router.put("/{tag_uid}", response_model=TagModel, dependencies=[admin_role_checker])
async def update_tag(
    tag_uid: UUID, tag_update_data: TagCreateModel, session: AsyncSession = Depends(get_session),
):
    return await tag_service.update_tag(tag_uid, tag_update_data, session)


@tags_router.delete(
    "/{tag_uid}", status_code=status.HTTP_204_NO_CONTENT, dependencies=[admin_role_checker]
)
async def delete_tag(tag_uid: UUID, session: AsyncSession = Depends(get_session)):
    await tag_service.delete_tag(tag_uid, session)
