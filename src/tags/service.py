from uuid import UUID

from sqlalchemy import delete, func, literal_column
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import IntegrityError
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth.dependencies import require_owner_or_admin
from src.books.cache import book_detail_cache
from src.books.invalidation import queue_invalidation
from src.books.service import BookService
from src.db.models import TAG_NAME_WHITESPACE_SQL, Book, BookTag, Tag, User
from src.errors import BookNotFound, TagAlreadyExists, TagNotFound

from .schemas import TagAddModel, TagCreateModel

book_service = BookService()


class TagService:
    async def get_tags(self, session: AsyncSession):
        statement = select(Tag).order_by(Tag.created_at.desc().nulls_last(), Tag.uid.desc())
        return (await session.exec(statement)).all()

    async def add_tags_to_book(
        self, book_uid: UUID, tag_data: TagAddModel, session: AsyncSession, *, actor: User
    ) -> Book:
        book = await book_service.get_book(book_uid, session, for_update=True)
        if book is None:
            raise BookNotFound()
        require_owner_or_admin(actor, book.user_uid)

        # Normalize requested names with the same PostgreSQL lower() used by the unique index.
        connection = await session.connection()
        normalized = await connection.execute(select(*(func.lower(item.name) for item in tag_data.tags)))
        names = set(normalized.one())
        query = (
            select(Tag.uid)
            .where(func.lower(func.btrim(Tag.name, literal_column(TAG_NAME_WHITESPACE_SQL))).in_(names))
            .order_by(Tag.uid)
            .with_for_update(read=True, key_share=True)
        )
        tag_ids = (await session.exec(query)).all()
        if len(tag_ids) != len(names):
            raise TagNotFound()

        links = insert(BookTag).values([{"book_id": book.uid, "tag_id": tag_id} for tag_id in tag_ids])
        await connection.execute(links.on_conflict_do_nothing(index_elements=["book_id", "tag_id"]))
        await session.refresh(book, ["tags", "reviews"])
        queue_invalidation(session, book.uid)
        await session.commit()
        await book_detail_cache.invalidate(book.uid)
        return book

    async def get_tag_for_update(self, tag_uid: UUID, session: AsyncSession) -> Tag:
        tag = await session.get(Tag, tag_uid, with_for_update=True, populate_existing=True)
        if tag is None:
            raise TagNotFound()
        return tag

    async def commit_unique_name(self, session: AsyncSession) -> None:
        try:
            await session.commit()
        except IntegrityError as error:
            await session.rollback()
            if getattr(error.orig.__cause__, "constraint_name", None) == "uq_tags_name_normalized":
                raise TagAlreadyExists() from error
            raise

    async def add_tag(self, tag_data: TagCreateModel, session: AsyncSession) -> Tag:
        tag = Tag(name=tag_data.name)
        session.add(tag)
        await self.commit_unique_name(session)
        return tag

    async def linked_book_uids(self, tag_uid: UUID, session: AsyncSession) -> list[UUID]:
        return list((await session.exec(select(BookTag.book_id).where(BookTag.tag_id == tag_uid))).all())

    async def update_tag(self, tag_uid: UUID, data: TagCreateModel, session: AsyncSession) -> Tag:
        tag = await self.get_tag_for_update(tag_uid, session)
        affected = await self.linked_book_uids(tag_uid, session)
        tag.name = data.name
        queue_invalidation(session, *affected)
        await self.commit_unique_name(session)
        await book_detail_cache.invalidate(*affected)
        return tag

    async def delete_tag(self, tag_uid: UUID, session: AsyncSession):
        await self.get_tag_for_update(tag_uid, session)
        affected = await self.linked_book_uids(tag_uid, session)
        connection = await session.connection()
        await connection.execute(delete(Tag.__table__).where(Tag.uid == tag_uid))
        queue_invalidation(session, *affected)
        await session.commit()
        await book_detail_cache.invalidate(*affected)
