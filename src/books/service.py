from datetime import datetime
from uuid import UUID

from sqlmodel import desc, select
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth.dependencies import require_owner_or_admin
from src.db.models import Book, User
from src.errors import BookNotFound

from .schemas import BookCreateModel, BookUpdateModel


class BookService:
    async def get_all_books(self, session: AsyncSession):
        statement = select(Book).order_by(desc(Book.created_at))

        result = await session.exec(statement)

        return result.all()

    async def get_user_books(self, user_uid: UUID, session: AsyncSession):
        statement = (
            select(Book)
            .where(Book.user_uid == user_uid)
            .order_by(desc(Book.created_at))
        )

        result = await session.exec(statement)

        return result.all()

    async def get_book(self, book_uid: UUID, session: AsyncSession, *, for_update: bool = False):
        return await session.get(Book, book_uid, with_for_update=for_update)

    async def create_book(self, book_data: BookCreateModel, user_uid: UUID, session: AsyncSession):
        book = Book(**book_data.model_dump(), user_uid=user_uid)
        session.add(book)
        await session.commit()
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
        await session.commit()
        return book

    async def delete_book(self, book_uid: UUID, session: AsyncSession, *, actor: User):
        book = await self.get_book(book_uid, session, for_update=True)
        if book is None:
            raise BookNotFound()
        require_owner_or_admin(actor, book.user_uid)
        await session.delete(book)
        await session.commit()
