from uuid import UUID

from fastapi import APIRouter, Depends, status
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth.dependencies import RoleChecker, get_current_user
from src.db.main import get_session
from src.db.models import User

from .schemas import ReviewCreateModel, ReviewModel, ReviewUpdateModel
from .service import ReviewService

review_service = ReviewService()
review_router = APIRouter()
admin_role_checker = Depends(RoleChecker(["admin"]))
user_role_checker = Depends(RoleChecker(["user", "admin"]))


@review_router.get("/", response_model=list[ReviewModel], dependencies=[admin_role_checker])
async def get_all_reviews(session: AsyncSession = Depends(get_session)):
    return await review_service.get_all_reviews(session)


@review_router.get("/{review_uid}", response_model=ReviewModel, dependencies=[user_role_checker])
async def get_review(review_uid: UUID, session: AsyncSession = Depends(get_session)):
    return await review_service.get_review(review_uid, session)


@review_router.post("/book/{book_uid}", response_model=ReviewModel, dependencies=[user_role_checker])
async def add_review_to_books(
    book_uid: UUID,
    review_data: ReviewCreateModel,
    actor: User = Depends(get_current_user),
    session: AsyncSession = Depends(get_session),
):
    return await review_service.add_review_to_book(book_uid, review_data, session, actor=actor)


@review_router.patch("/{review_uid}", response_model=ReviewModel, dependencies=[user_role_checker])
async def update_review(
    review_uid: UUID,
    data: ReviewUpdateModel,
    actor: User = Depends(get_current_user),
    session: AsyncSession = Depends(get_session),
):
    return await review_service.update_review(review_uid, data, session, actor=actor)


@review_router.delete(
    "/{review_uid}", dependencies=[user_role_checker], status_code=status.HTTP_204_NO_CONTENT
)
async def delete_review(
    review_uid: UUID,
    actor: User = Depends(get_current_user),
    session: AsyncSession = Depends(get_session),
):
    await review_service.delete_review(review_uid, session, actor=actor)
