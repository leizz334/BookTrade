"""External HTTP routes for Catalog Service (/books, /reviews, /tags, /favorites, /analytics)."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response, status
from sqlalchemy.ext.asyncio import AsyncSession

from bt_common.auth_verify import AuthenticatedActor
from bt_common.errors import BookNotFound

from .auth import require_live_admin, require_user_or_admin
from .cache import get_book_detail_cache
from .config import get_settings
from .db import get_session, get_session_factory
from .ranking import Window, ranked_books, record_view
from .schemas import (
    MAX_BOOK_PAGE,
    Book,
    BookBrowseQuery,
    BookCreateModel,
    BookDetailModel,
    BookPage,
    BookUpdateModel,
    FavoritePage,
    PopularBooks,
    ReviewCreateModel,
    ReviewModel,
    ReviewUpdateModel,
    TagAddModel,
    TagCreateModel,
    TagModel,
    UvEstimate,
)
from .service import BookService, FavoriteService, ReviewService, TagService
from .uv import RETENTION_DAYS, estimate, observe_catalog, today_utc

FILTER_PATTERN = r"^[^\x00]*[^\x00\s\x1c-\x1f][^\x00]*$"

book_router = APIRouter()
review_router = APIRouter()
tags_router = APIRouter()
favorite_router = APIRouter()
analytics_router = APIRouter()

book_service = BookService()
review_service = ReviewService()
tag_service = TagService()
favorite_service = FavoriteService()


def browse_query(
    page: Annotated[int, Query(ge=1, le=MAX_BOOK_PAGE)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
    q: Annotated[str | None, Query(max_length=100, pattern=FILTER_PATTERN)] = None,
    author: Annotated[str | None, Query(max_length=100, pattern=FILTER_PATTERN)] = None,
    language: Annotated[str | None, Query(max_length=35, pattern=FILTER_PATTERN)] = None,
    tag: Annotated[str | None, Query(max_length=100, pattern=FILTER_PATTERN)] = None,
) -> BookBrowseQuery:
    return BookBrowseQuery(
        page,
        page_size,
        q.strip() if q else None,
        author.strip() if author else None,
        language.strip() if language else None,
        tag.strip() if tag else None,
    )


# ---- Books ----

@book_router.get("/", response_model=BookPage)
async def get_all_books(
    request: Request,
    response: Response,
    query: BookBrowseQuery = Depends(browse_query),
    session: AsyncSession = Depends(get_session),
):
    result = await book_service.get_page(query, session)
    if get_settings().BOOK_UV_ENABLED:
        await session.rollback()
        await observe_catalog(request, response)
    return result


@book_router.get("/user/{user_uid}", response_model=BookPage)
async def get_user_book_submissions(
    user_uid: UUID,
    query: BookBrowseQuery = Depends(browse_query),
    session: AsyncSession = Depends(get_session),
    _actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    return await book_service.get_page(query, session, owner_uid=user_uid)


@book_router.post("/", status_code=status.HTTP_201_CREATED, response_model=Book)
async def create_a_book(
    book_data: BookCreateModel,
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    return await book_service.create_book(book_data, actor.uid, session)


@book_router.get("/tags", response_model=list[TagModel])
async def get_catalog_tags(session: AsyncSession = Depends(get_session)):
    return await book_service.get_public_tags(session)


@book_router.get("/popular", response_model=PopularBooks)
async def get_popular_books(window: Window = "day", limit: Annotated[int, Query(ge=1, le=50)] = 20):
    async with get_session_factory()() as session:
        return await ranked_books(session, window, limit, now=datetime.now(UTC))


@book_router.get(
    "/{book_uid}",
    response_model=BookDetailModel,
    responses={503: {"description": "Detail origin is busy or timed out; retry with backoff"}},
)
async def get_book(book_uid: UUID, request: Request, response: Response) -> BookDetailModel:
    detail = await get_book_detail_cache().get_or_load(book_uid, lambda: book_service.load_detail(book_uid))
    if detail is None:
        raise BookNotFound()
    await record_view(book_uid, request.client.host if request.client else None)
    await observe_catalog(request, response)
    return detail


@book_router.patch("/{book_uid}", response_model=Book)
async def update_book(
    book_uid: UUID,
    book_update_data: BookUpdateModel,
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    return await book_service.update_book(book_uid, book_update_data, session, actor=actor)


@book_router.delete("/{book_uid}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_book(
    book_uid: UUID,
    request: Request,
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    await book_service.delete_book(
        book_uid,
        session,
        actor=actor,
        trade_client=request.app.state.trade_client,
    )


# ---- Reviews ----

@review_router.get("/", response_model=list[ReviewModel])
async def get_all_reviews(
    session: AsyncSession = Depends(get_session),
    _admin: AuthenticatedActor = Depends(require_live_admin),
):
    return await review_service.get_all_reviews(session)


@review_router.get("/{review_uid}", response_model=ReviewModel)
async def get_review(
    review_uid: UUID,
    session: AsyncSession = Depends(get_session),
    _actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    return await review_service.get_review(review_uid, session)


@review_router.post("/book/{book_uid}", response_model=ReviewModel)
async def add_review_to_books(
    book_uid: UUID,
    review_data: ReviewCreateModel,
    actor: AuthenticatedActor = Depends(require_user_or_admin),
    session: AsyncSession = Depends(get_session),
):
    return await review_service.add_review_to_book(book_uid, review_data, session, actor=actor)


@review_router.patch("/{review_uid}", response_model=ReviewModel)
async def update_review(
    review_uid: UUID,
    data: ReviewUpdateModel,
    actor: AuthenticatedActor = Depends(require_user_or_admin),
    session: AsyncSession = Depends(get_session),
):
    return await review_service.update_review(review_uid, data, session, actor=actor)


@review_router.delete("/{review_uid}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_review(
    review_uid: UUID,
    actor: AuthenticatedActor = Depends(require_user_or_admin),
    session: AsyncSession = Depends(get_session),
):
    await review_service.delete_review(review_uid, session, actor=actor)


# ---- Tags ----

@tags_router.get("/", response_model=list[TagModel])
async def get_all_tags(
    session: AsyncSession = Depends(get_session),
    _actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    return await tag_service.get_tags(session)


@tags_router.post("/", response_model=TagModel, status_code=status.HTTP_201_CREATED)
async def add_tag(
    tag_data: TagCreateModel,
    session: AsyncSession = Depends(get_session),
    _admin: AuthenticatedActor = Depends(require_live_admin),
):
    return await tag_service.add_tag(tag_data, session)


@tags_router.post("/book/{book_uid}/tags", response_model=BookDetailModel)
async def add_tags_to_book(
    book_uid: UUID,
    tag_data: TagAddModel,
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    return await tag_service.add_tags_to_book(book_uid, tag_data, session, actor=actor)


@tags_router.put("/{tag_uid}", response_model=TagModel)
async def update_tag(
    tag_uid: UUID,
    tag_update_data: TagCreateModel,
    session: AsyncSession = Depends(get_session),
    _admin: AuthenticatedActor = Depends(require_live_admin),
):
    return await tag_service.update_tag(tag_uid, tag_update_data, session)


@tags_router.delete("/{tag_uid}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_tag(
    tag_uid: UUID,
    session: AsyncSession = Depends(get_session),
    _admin: AuthenticatedActor = Depends(require_live_admin),
):
    await tag_service.delete_tag(tag_uid, session)


# ---- Favorites ----

@favorite_router.get("/", response_model=FavoritePage)
async def favorites(
    response: Response,
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
    page: Annotated[int, Query(ge=1, le=10_000)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
):
    response.headers["Cache-Control"] = "no-store"
    return await favorite_service.page(session, actor.uid, page, page_size)


@favorite_router.put("/{book_uid}", status_code=204)
async def add_favorite(
    book_uid: UUID,
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    await favorite_service.add(session, actor.uid, book_uid)


@favorite_router.delete("/{book_uid}", status_code=204)
async def remove_favorite(
    book_uid: UUID,
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    await favorite_service.remove(session, actor.uid, book_uid)


# ---- Analytics (Daily UV) ----

@analytics_router.get("/uv", response_model=UvEstimate)
async def book_uv(
    response: Response,
    day: date | None = None,
    _admin: AuthenticatedActor = Depends(require_live_admin),
):
    current = today_utc()
    day = day or current
    if not current - timedelta(days=RETENTION_DAYS) <= day <= current:
        raise HTTPException(422, "Day is outside the available UTC window")
    count = await estimate(day)
    response.headers["Cache-Control"] = "no-store"
    return UvEstimate(day=day, available=count is not None, estimate=count)
