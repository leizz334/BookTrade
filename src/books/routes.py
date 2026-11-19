from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query, status
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth.dependencies import RoleChecker, get_current_user
from src.books.service import BookService
from src.db.main import get_session
from src.db.models import User

from .schemas import Book, BookBrowseQuery, BookCreateModel, BookDetailModel, BookPage, BookUpdateModel
from src.errors import BookNotFound

book_router = APIRouter()
book_service = BookService()
role_checker = Depends(RoleChecker(["admin", "user"]))


def browse_query(
    page: Annotated[int, Query(ge=1, le=10_000)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
    q: Annotated[str | None, Query(max_length=100, pattern=r"\S")] = None,
    author: Annotated[str | None, Query(max_length=100, pattern=r"\S")] = None,
    language: Annotated[str | None, Query(max_length=35, pattern=r"\S")] = None,
) -> BookBrowseQuery:
    return BookBrowseQuery(
        page, page_size, q.strip() if q else None, author.strip() if author else None,
        language.strip() if language else None,
    )


@book_router.get("/", response_model=BookPage)
async def get_all_books(
    query: BookBrowseQuery = Depends(browse_query), session: AsyncSession = Depends(get_session),
):
    return await book_service.get_page(query, session)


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


@book_router.get(
    "/{book_uid}", response_model=BookDetailModel
)
async def get_book(
    book_uid: UUID,
    session: AsyncSession = Depends(get_session),
) -> dict:
    book = await book_service.get_book(book_uid, session)

    if book:
        return book
    else:
        raise BookNotFound()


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
