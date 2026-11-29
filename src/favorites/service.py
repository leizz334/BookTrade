from uuid import UUID

from sqlalchemy import delete
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import lazyload
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from src.db.models import Book, BookFavorite
from src.errors import BookNotFound

from .schemas import FavoriteItem, FavoritePage


class FavoriteService:
    async def add(self, session: AsyncSession, user: UUID, book: UUID) -> None:
        # A concurrent catalog delete cannot invalidate the FK between our check and insert.
        query = select(Book.uid).where(Book.uid == book).with_for_update(read=True, key_share=True)
        if (await session.exec(query)).one_or_none() is None:
            raise BookNotFound()
        table = BookFavorite.__table__
        statement = insert(table).values(user_uid=user, book_uid=book).on_conflict_do_nothing(
            index_elements=[table.c.user_uid, table.c.book_uid],
        )
        await session.exec(statement)
        await session.commit()

    async def remove(self, session: AsyncSession, user: UUID, book: UUID) -> None:
        await session.exec(delete(BookFavorite).where(BookFavorite.user_uid == user, BookFavorite.book_uid == book))
        await session.commit()

    async def page(self, session: AsyncSession, user: UUID, page: int, size: int) -> FavoritePage:
        query = (select(Book, BookFavorite.created_at)
                 .join(BookFavorite, BookFavorite.book_uid == Book.uid)
                 .where(BookFavorite.user_uid == user)
                 .options(lazyload(Book.reviews), lazyload(Book.tags))
                 .order_by(BookFavorite.created_at.desc(), BookFavorite.book_uid.desc())
                 .offset((page - 1) * size).limit(size + 1))
        results = (await session.exec(query)).all()
        return FavoritePage(items=[FavoriteItem(book=book, favorited_at=created) for book, created in results[:size]],
                            page=page, page_size=size, has_next=len(results) > size)
