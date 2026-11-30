from datetime import UTC, datetime
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request, Response, status
from sqlmodel.ext.asyncio.session import AsyncSession

from src.analytics.uv import observe_catalog
from src.auth.dependencies import RoleChecker, get_current_user
from src.books.service import BookService, detail_sessions
from src.config import Config
from src.db.main import get_session
from src.db.models import User
from src.errors import BookNotFound
from src.tags.schemas import TagModel

from .cache import book_detail_cache
from .ranking import Window, ranked_books, record_view
from .schemas import (
    MAX_BOOK_PAGE, Book, BookBrowseQuery, BookCreateModel, BookDetailModel, BookPage, BookUpdateModel, PopularBooks,
)

book_router = APIRouter()
book_service = BookService()
role_checker = Depends(RoleChecker(["admin", "user"]))
FILTER_PATTERN = r"^[^\x00]*[^\x00\s\x1c-\x1f][^\x00]*$"


def browse_query(
    page: Annotated[int, Query(ge=1, le=MAX_BOOK_PAGE)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
    q: Annotated[str | None, Query(max_length=100, pattern=FILTER_PATTERN)] = None,
    author: Annotated[str | None, Query(max_length=100, pattern=FILTER_PATTERN)] = None,
    language: Annotated[str | None, Query(max_length=35, pattern=FILTER_PATTERN)] = None,
    tag: Annotated[str | None, Query(max_length=100, pattern=FILTER_PATTERN)] = None,
) -> BookBrowseQuery:
    return BookBrowseQuery(
        page, page_size, q.strip() if q else None, author.strip() if author else None,
        language.strip() if language else None, tag.strip() if tag else None,
    )


@book_router.get("/", response_model=BookPage)
async def get_all_books(
    request: Request, response: Response,
    query: BookBrowseQuery = Depends(browse_query), session: AsyncSession = Depends(get_session),
):
    result = await book_service.get_page(query, session)
    if Config.BOOK_UV_ENABLED:
        await session.rollback()  # Return the PG connection before optional Redis I/O.
        await observe_catalog(request, response)
    return result


@book_router.get("/user/{user_uid}", response_model=BookPage, dependencies=[role_checker])
async def get_user_book_submissions(
    user_uid: UUID,
    query: BookBrowseQuery = Depends(browse_query),
    session: AsyncSession = Depends(get_session),
):
    return await book_service.get_page(query, session, owner_uid=user_uid)


@book_router.post(
    "/",
    status_code=status.HTTP_201_CREATED,
    response_model=Book,
    dependencies=[role_checker],
)
async def create_a_book(
    book_data: BookCreateModel,
    session: AsyncSession = Depends(get_session),
    actor: User = Depends(get_current_user),
) -> dict:
    new_book = await book_service.create_book(book_data, actor.uid, session)
    return new_book


@book_router.get("/tags", response_model=list[TagModel])
async def get_catalog_tags(session: AsyncSession = Depends(get_session)):
    return await book_service.get_public_tags(session)


@book_router.get("/popular", response_model=PopularBooks)
async def get_popular_books(window: Window = "day", limit: Annotated[int, Query(ge=1, le=50)] = 20):
    async with detail_sessions() as session:
        return await ranked_books(session, window, limit, now=datetime.now(UTC))


@book_router.get(
    "/{book_uid}", response_model=BookDetailModel,
    responses={503: {"description": "Detail origin is busy or timed out; retry with backoff"}},
)
async def get_book(book_uid: UUID, request: Request, response: Response) -> BookDetailModel:
    detail = await book_detail_cache.get_or_load(book_uid, lambda: book_service.load_detail(book_uid))
    if detail is None:
        raise BookNotFound()
    await record_view(book_uid, request.client.host if request.client else None)
    await observe_catalog(request, response)
    return detail


@book_router.patch("/{book_uid}", response_model=Book, dependencies=[role_checker])
async def update_book(
    book_uid: UUID,
    book_update_data: BookUpdateModel,
    session: AsyncSession = Depends(get_session),
    actor: User = Depends(get_current_user),
) -> dict:
    return await book_service.update_book(book_uid, book_update_data, session, actor=actor)


@book_router.delete(
    "/{book_uid}", status_code=status.HTTP_204_NO_CONTENT, dependencies=[role_checker]
)
async def delete_book(
    book_uid: UUID,
    session: AsyncSession = Depends(get_session),
    actor: User = Depends(get_current_user),
):
    await book_service.delete_book(book_uid, session, actor=actor)
