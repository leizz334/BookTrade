from datetime import datetime
from uuid import UUID

from sqlalchemy import delete, func, literal_column, or_
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.orm import lazyload
from sqlalchemy.ext.asyncio import async_sessionmaker
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth.dependencies import require_owner_or_admin
from src.config import Config
from src.db.main import async_engine
from src.db.models import TAG_NAME_WHITESPACE_SQL, Book, BookTag, Tag, User
from src.errors import BookAlreadyExists, BookDetailUnavailable, BookHasListings, BookNotFound

from .cache import book_detail_cache
from .invalidation import queue_invalidation
from .schemas import MAX_BOOK_PAGE, BookBrowseQuery, BookCreateModel, BookDetailModel, BookPage, BookUpdateModel


detail_sessions = async_sessionmaker(async_engine, class_=AsyncSession)


class BookService:
    async def load_detail(self, book_uid: UUID) -> BookDetailModel | None:
        # Close the session before the caller fills Redis. Cache hits never open it.
        try:
            async with detail_sessions() as session:
                # Let PG cancel a blocked statement before the client-side deadline.
                # The setting is transaction-local and never leaks into pooled writes.
                ms = max(1, int(Config.BOOK_DETAIL_ORIGIN_TIMEOUT_SECONDS * 800))
                conn = await session.connection()
                await conn.exec_driver_sql(f"SET LOCAL statement_timeout = {ms}")
                book = await self.get_book(book_uid, session)
                return BookDetailModel.model_validate(book, from_attributes=True) if book is not None else None
        except DBAPIError as error:
            if getattr(error.orig, "sqlstate", None) == "57014":
                raise BookDetailUnavailable() from None
            raise

    async def get_page(
        self, query: BookBrowseQuery, session: AsyncSession, *, owner_uid: UUID | None = None
    ) -> BookPage:
        statement = select(Book).options(lazyload(Book.reviews), lazyload(Book.tags))
        if owner_uid is not None:
            statement = statement.where(Book.user_uid == owner_uid)
        if query.q is not None:
            statement = statement.where(or_(
                Book.title.icontains(query.q, autoescape=True),
                Book.author.icontains(query.q, autoescape=True),
                Book.isbn.icontains(query.q, autoescape=True),
            ))
        if query.author is not None:
            statement = statement.where(Book.author.icontains(query.author, autoescape=True))
        if query.language is not None:
            statement = statement.where(func.lower(Book.language) == query.language.lower())
        if query.tag is not None:
            normalized_tag = query.tag.strip().lower()
            tagged_books = (
                select(BookTag.book_id)
                .join(Tag, Tag.uid == BookTag.tag_id)
                .where(func.lower(func.btrim(Tag.name, literal_column(TAG_NAME_WHITESPACE_SQL))) == normalized_tag)
            )
            statement = statement.where(Book.uid.in_(tagged_books))
        statement = (
            statement.order_by(Book.created_at.desc().nulls_last(), Book.uid.desc())
            .offset(query.offset)
            .limit(query.page_size + 1)
        )
        books = (await session.exec(statement)).all()
        return BookPage(
            items=books[:query.page_size], page=query.page, page_size=query.page_size,
            has_next=query.page < MAX_BOOK_PAGE and len(books) > query.page_size,
        )

    async def get_book(self, book_uid: UUID, session: AsyncSession, *, for_update: bool = False):
        return await session.get(Book, book_uid, with_for_update=for_update, populate_existing=for_update)

    async def create_book(self, book_data: BookCreateModel, user_uid: UUID, session: AsyncSession):
        book = Book(**book_data.model_dump(), user_uid=user_uid)
        session.add(book)
        try:
            await session.flush()
            queue_invalidation(session, book.uid)
            await session.commit()
        except IntegrityError as error:
            await session.rollback()
            if getattr(error.orig.__cause__, "constraint_name", None) == "uq_books_isbn_not_null":
                raise BookAlreadyExists() from error
            raise
        await book_detail_cache.invalidate(book.uid)
        return book

    async def update_book(
        self, book_uid: UUID, update_data: BookUpdateModel, session: AsyncSession, *, actor: User
    ):
        book = await self.get_book(book_uid, session, for_update=True)
        if book is None:
            raise BookNotFound()
        require_owner_or_admin(actor, book.user_uid)
        for field, value in update_data.model_dump(exclude_unset=True).items():
            setattr(book, field, value)
        book.update_at = datetime.now()
        queue_invalidation(session, book_uid)
        try:
            await session.commit()
        except IntegrityError as error:
            await session.rollback()
            if getattr(error.orig.__cause__, "constraint_name", None) == "uq_books_isbn_not_null":
                raise BookAlreadyExists() from error
            raise
        await book_detail_cache.invalidate(book_uid)
        return book

    async def get_public_tags(self, session: AsyncSession):
        statement = select(Tag).order_by(Tag.name.asc(), Tag.uid.asc())
        return (await session.exec(statement)).all()

    async def delete_book(self, book_uid: UUID, session: AsyncSession, *, actor: User):
        book = await self.get_book(book_uid, session, for_update=True)
        if book is None:
            raise BookNotFound()
        require_owner_or_admin(actor, book.user_uid)
        connection = await session.connection()
        try:
            await connection.execute(delete(Book.__table__).where(Book.uid == book_uid))
            queue_invalidation(session, book_uid)
            await session.commit()
        except IntegrityError as error:
            await session.rollback()
            if getattr(error.orig.__cause__, "constraint_name", None) == "fk_listings_book":
                raise BookHasListings() from error
            raise
        await book_detail_cache.invalidate(book_uid)
