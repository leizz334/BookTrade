"""Domain services for Catalog Service (Books + 3-Phase Deletion Barrier, Reviews, Tags, Favorites)."""

from __future__ import annotations

from datetime import datetime, timedelta
from uuid import UUID

from sqlalchemy import delete, func, literal_column, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import lazyload

from bt_common.auth_verify import AuthenticatedActor, require_owner_or_admin
from bt_common.errors import (
    BookAlreadyExists,
    BookDeleting,
    BookDetailUnavailable,
    BookHasListings,
    BookNotFound,
    CatalogBarrierUnavailable,
    ReviewNotFound,
    TagAlreadyExists,
    TagNotFound,
)
from bt_common.http_client import InternalClientError, InternalHTTPClient, TimeoutProfile
from bt_common.telemetry import emit

from .cache import get_book_detail_cache
from .config import get_settings
from .db import get_session_factory
from .models import (
    TAG_NAME_WHITESPACE_SQL,
    BookLifecycleStatus,
    CatalogBook,
    CatalogBookFavorite,
    CatalogBookTag,
    CatalogReview,
    CatalogTag,
)
from .outbox import queue_book_deleted, queue_book_upserted, queue_invalidation
from .schemas import (
    MAX_BOOK_PAGE,
    BookBrowseQuery,
    BookCreateModel,
    BookDetailModel,
    BookPage,
    BookUpdateModel,
    FavoriteItem,
    FavoritePage,
    ReviewCreateModel,
    ReviewUpdateModel,
    TagAddModel,
    TagCreateModel,
)


def _constraint_name(error: IntegrityError) -> str | None:
    orig = getattr(error, "orig", None)
    cause = getattr(orig, "__cause__", None)
    return getattr(cause, "constraint_name", None) or getattr(orig, "constraint_name", None)


class BookService:
    async def load_detail(self, book_uid: UUID) -> BookDetailModel | None:
        s = get_settings()
        try:
            async with get_session_factory()() as session:
                ms = max(1, int(s.BOOK_DETAIL_ORIGIN_TIMEOUT_SECONDS * 800))
                conn = await session.connection()
                await conn.exec_driver_sql(f"SET LOCAL statement_timeout = {ms}")
                book = await session.get(CatalogBook, book_uid)
                if book is None or book.lifecycle_status != BookLifecycleStatus.ACTIVE:
                    return None
                return BookDetailModel.model_validate(book, from_attributes=True)
        except DBAPIError as error:
            if getattr(error.orig, "sqlstate", None) == "57014":
                raise BookDetailUnavailable() from None
            raise

    async def get_page(
        self, query: BookBrowseQuery, session: AsyncSession, *, owner_uid: UUID | None = None
    ) -> BookPage:
        stmt = (
            select(CatalogBook)
            .options(lazyload(CatalogBook.reviews), lazyload(CatalogBook.tags))
            .where(CatalogBook.lifecycle_status == BookLifecycleStatus.ACTIVE)
        )
        if owner_uid is not None:
            stmt = stmt.where(CatalogBook.user_uid == owner_uid)
        if query.q is not None:
            stmt = stmt.where(
                or_(
                    CatalogBook.title.icontains(query.q, autoescape=True),
                    CatalogBook.author.icontains(query.q, autoescape=True),
                    CatalogBook.isbn.icontains(query.q, autoescape=True),
                )
            )
        if query.author is not None:
            stmt = stmt.where(CatalogBook.author.icontains(query.author, autoescape=True))
        if query.language is not None:
            stmt = stmt.where(func.lower(CatalogBook.language) == query.language.lower())
        if query.tag is not None:
            normalized_tag = query.tag.strip().lower()
            tagged_books = (
                select(CatalogBookTag.book_id)
                .join(CatalogTag, CatalogTag.uid == CatalogBookTag.tag_id)
                .where(
                    func.lower(func.btrim(CatalogTag.name, literal_column(TAG_NAME_WHITESPACE_SQL))) == normalized_tag
                )
            )
            stmt = stmt.where(CatalogBook.uid.in_(tagged_books))
        stmt = (
            stmt.order_by(CatalogBook.created_at.desc().nulls_last(), CatalogBook.uid.desc())
            .offset(query.offset)
            .limit(query.page_size + 1)
        )
        books = (await session.execute(stmt)).scalars().all()
        return BookPage(
            items=books[: query.page_size],
            page=query.page,
            page_size=query.page_size,
            has_next=query.page < MAX_BOOK_PAGE and len(books) > query.page_size,
        )

    async def get_book(self, book_uid: UUID, session: AsyncSession, *, for_update: bool = False) -> CatalogBook | None:
        return await session.get(CatalogBook, book_uid, with_for_update=for_update, populate_existing=for_update)

    async def create_book(self, book_data: BookCreateModel, user_uid: UUID, session: AsyncSession) -> CatalogBook:
        book = CatalogBook(**book_data.model_dump(), user_uid=user_uid, lifecycle_status=BookLifecycleStatus.ACTIVE, catalog_version=1)
        session.add(book)
        try:
            await session.flush()
            queue_invalidation(session, book.uid)
            queue_book_upserted(session, book)
            await session.commit()
        except IntegrityError as error:
            await session.rollback()
            if _constraint_name(error) == "uq_books_isbn_not_null":
                raise BookAlreadyExists() from error
            raise
        await get_book_detail_cache().invalidate(book.uid)
        await session.refresh(book)
        return book

    async def update_book(
        self, book_uid: UUID, update_data: BookUpdateModel, session: AsyncSession, *, actor: AuthenticatedActor
    ) -> CatalogBook:
        book = await self.get_book(book_uid, session, for_update=True)
        if book is None:
            raise BookNotFound()
        require_owner_or_admin(actor, book.user_uid)
        if book.lifecycle_status == BookLifecycleStatus.DELETING:
            raise BookDeleting()
        for field, value in update_data.model_dump(exclude_unset=True).items():
            setattr(book, field, value)
        book.catalog_version += 1
        book.update_at = datetime.now()
        queue_invalidation(session, book_uid)
        queue_book_upserted(session, book)
        try:
            await session.commit()
        except IntegrityError as error:
            await session.rollback()
            if _constraint_name(error) == "uq_books_isbn_not_null":
                raise BookAlreadyExists() from error
            raise
        await get_book_detail_cache().invalidate(book_uid)
        await session.refresh(book)
        return book

    async def get_public_tags(self, session: AsyncSession) -> list[CatalogTag]:
        stmt = select(CatalogTag).order_by(CatalogTag.name.asc(), CatalogTag.uid.asc())
        return list((await session.execute(stmt)).scalars().all())

    async def delete_book(
        self,
        book_uid: UUID,
        session: AsyncSession,
        *,
        actor: AuthenticatedActor,
        trade_client: InternalHTTPClient,
    ) -> None:
        """Three-phase deletion barrier protocol (V2 Contract Section 2).

        Phase 1: Lock book row, verify auth, persist DELETING + increment catalog_version, COMMIT immediately.
        Phase 2: Call Trade/Inventory deletion barrier RPC with NO catalog_db lock held.
        Phase 3: On 200 BarrierEstablished -> delete book + enqueue cache invalidation;
                 On 409 BookHasListings -> revert DELETING -> ACTIVE and raise 409;
                 On 5xx/timeout -> keep DELETING for background crash recovery and raise 503.
        """
        # Phase 1: Durable deletion intent (releases catalog_db row lock before remote call).
        book = await self.get_book(book_uid, session, for_update=True)
        if book is None:
            raise BookNotFound()
        require_owner_or_admin(actor, book.user_uid)
        if book.lifecycle_status == BookLifecycleStatus.ACTIVE:
            book.lifecycle_status = BookLifecycleStatus.DELETING
            book.catalog_version += 1
            book.deleting_since = (await session.execute(select(func.clock_timestamp()))).scalar_one()
            book.update_at = datetime.now()
        catalog_version = int(book.catalog_version)
        await session.commit()

        # Phase 2 & 3: Synchronize with Trade/Inventory barrier and finalize.
        outcome = await self._execute_barrier_and_finalize(book_uid, catalog_version, session, trade_client)
        if outcome == "has_listings":
            raise BookHasListings()
        if outcome == "unavailable":
            raise CatalogBarrierUnavailable()

    async def _execute_barrier_and_finalize(
        self,
        book_uid: UUID,
        catalog_version: int,
        session: AsyncSession,
        trade_client: InternalHTTPClient,
    ) -> str:
        try:
            resp = await trade_client.post(
                f"/internal/v1/catalog-barriers/books/{book_uid}/delete-check",
                json_body={"catalog_version": catalog_version},
                timeout=TimeoutProfile(connect=0.3, read=1.5, write=0.5, pool=0.4, total=2.2),
                idempotent=True,
                retries=1,
            )
        except InternalClientError:
            emit("catalog.delete_barrier.unavailable", service="catalog", book_uid=book_uid, catalog_version=catalog_version)
            return "unavailable"

        if resp.status_code == 409:
            # Revert DELETING -> ACTIVE only if still matching this deletion attempt.
            await session.execute(
                update(CatalogBook)
                .where(
                    CatalogBook.uid == book_uid,
                    CatalogBook.lifecycle_status == BookLifecycleStatus.DELETING,
                    CatalogBook.catalog_version == catalog_version,
                )
                .values(
                    lifecycle_status=BookLifecycleStatus.ACTIVE,
                    deleting_since=None,
                    update_at=datetime.now(),
                )
            )
            await session.commit()
            emit("catalog.delete_barrier.rejected", service="catalog", book_uid=book_uid, reason="book_has_listings")
            return "has_listings"

        if resp.status_code != 200:
            emit("catalog.delete_barrier.unavailable", service="catalog", book_uid=book_uid, status=resp.status_code)
            return "unavailable"

        # Phase 3: Physical delete + local invalidation + RabbitMQ book.deleted.v1 in one catalog_db transaction.
        await session.execute(
            delete(CatalogBook).where(
                CatalogBook.uid == book_uid,
                CatalogBook.lifecycle_status == BookLifecycleStatus.DELETING,
            )
        )
        queue_invalidation(session, book_uid)
        queue_book_deleted(session, book_uid, catalog_version)
        await session.commit()
        await get_book_detail_cache().invalidate(book_uid)
        emit("catalog.delete_barrier.completed", service="catalog", book_uid=book_uid, catalog_version=catalog_version)
        return "deleted"

    async def recover_stuck_deleting_books(
        self,
        sessions: async_sessionmaker[AsyncSession],
        trade_client: InternalHTTPClient,
        *,
        grace_seconds: int | None = None,
        batch_size: int = 20,
    ) -> dict[str, int]:
        """Crash recovery scanner for books stuck in DELETING past the grace window."""
        grace = get_settings().DELETING_RECOVERY_GRACE_SECONDS if grace_seconds is None else grace_seconds
        async with sessions() as session:
            cutoff = func.clock_timestamp() - timedelta(seconds=grace)
            rows = (
                await session.execute(
                    select(CatalogBook.uid, CatalogBook.catalog_version)
                    .where(
                        CatalogBook.lifecycle_status == BookLifecycleStatus.DELETING,
                        or_(CatalogBook.deleting_since.is_(None), CatalogBook.deleting_since <= cutoff),
                    )
                    .order_by(CatalogBook.deleting_since.asc().nulls_first(), CatalogBook.uid.asc())
                    .limit(batch_size)
                )
            ).all()

        counts = {"deleted": 0, "reverted": 0, "unavailable": 0}
        for uid, ver in rows:
            async with sessions() as session:
                outcome = await self._execute_barrier_and_finalize(uid, int(ver), session, trade_client)
                if outcome == "deleted":
                    counts["deleted"] += 1
                elif outcome == "has_listings":
                    counts["reverted"] += 1
                else:
                    counts["unavailable"] += 1
        return counts


class ReviewService:
    async def add_review_to_book(
        self, book_uid: UUID, review_data: ReviewCreateModel, session: AsyncSession, *, actor: AuthenticatedActor
    ) -> CatalogReview:
        book = await session.get(CatalogBook, book_uid, with_for_update=True, populate_existing=True)
        if book is None:
            raise BookNotFound()
        if book.lifecycle_status == BookLifecycleStatus.DELETING:
            raise BookDeleting()
        review = CatalogReview(**review_data.model_dump(), user_uid=actor.uid, book_uid=book.uid)
        session.add(review)
        queue_invalidation(session, review.book_uid)
        await session.commit()
        if review.book_uid is not None:
            await get_book_detail_cache().invalidate(review.book_uid)
        await session.refresh(review)
        return review

    async def get_review(self, review_uid: UUID, session: AsyncSession, *, for_update: bool = False) -> CatalogReview:
        review = await session.get(CatalogReview, review_uid, with_for_update=for_update, populate_existing=for_update)
        if review is None:
            raise ReviewNotFound()
        return review

    async def get_all_reviews(self, session: AsyncSession) -> list[CatalogReview]:
        stmt = select(CatalogReview).order_by(CatalogReview.created_at.desc().nulls_last(), CatalogReview.uid.desc())
        return list((await session.execute(stmt)).scalars().all())

    async def update_review(
        self, review_uid: UUID, data: ReviewUpdateModel, session: AsyncSession, *, actor: AuthenticatedActor
    ) -> CatalogReview:
        review = await self.get_review(review_uid, session, for_update=True)
        require_owner_or_admin(actor, review.user_uid)
        for field, value in data.model_dump(exclude_unset=True).items():
            setattr(review, field, value)
        review.update_at = datetime.now()
        queue_invalidation(session, review.book_uid)
        await session.commit()
        if review.book_uid is not None:
            await get_book_detail_cache().invalidate(review.book_uid)
        await session.refresh(review)
        return review

    async def delete_review(self, review_uid: UUID, session: AsyncSession, *, actor: AuthenticatedActor) -> None:
        review = await self.get_review(review_uid, session, for_update=True)
        require_owner_or_admin(actor, review.user_uid)
        book_uid = review.book_uid
        await session.delete(review)
        queue_invalidation(session, book_uid)
        await session.commit()
        if book_uid is not None:
            await get_book_detail_cache().invalidate(book_uid)


class TagService:
    async def get_tags(self, session: AsyncSession) -> list[CatalogTag]:
        stmt = select(CatalogTag).order_by(CatalogTag.created_at.desc().nulls_last(), CatalogTag.uid.desc())
        return list((await session.execute(stmt)).scalars().all())

    async def add_tags_to_book(
        self, book_uid: UUID, tag_data: TagAddModel, session: AsyncSession, *, actor: AuthenticatedActor
    ) -> CatalogBook:
        book = await session.get(CatalogBook, book_uid, with_for_update=True, populate_existing=True)
        if book is None:
            raise BookNotFound()
        require_owner_or_admin(actor, book.user_uid)
        if book.lifecycle_status == BookLifecycleStatus.DELETING:
            raise BookDeleting()

        connection = await session.connection()
        normalized = await connection.execute(select(*(func.lower(item.name) for item in tag_data.tags)))
        names = set(normalized.one())
        query = (
            select(CatalogTag.uid)
            .where(func.lower(func.btrim(CatalogTag.name, literal_column(TAG_NAME_WHITESPACE_SQL))).in_(names))
            .order_by(CatalogTag.uid)
            .with_for_update(read=True, key_share=True)
        )
        tag_ids = (await session.execute(query)).scalars().all()
        if len(tag_ids) != len(names):
            raise TagNotFound()

        links = insert(CatalogBookTag).values([{"book_id": book.uid, "tag_id": tag_id} for tag_id in tag_ids])
        await connection.execute(links.on_conflict_do_nothing(index_elements=["book_id", "tag_id"]))
        queue_invalidation(session, book.uid)
        await session.commit()
        await session.refresh(book, ["tags", "reviews"])
        await get_book_detail_cache().invalidate(book.uid)
        return book

    async def get_tag_for_update(self, tag_uid: UUID, session: AsyncSession) -> CatalogTag:
        tag = await session.get(CatalogTag, tag_uid, with_for_update=True, populate_existing=True)
        if tag is None:
            raise TagNotFound()
        return tag

    async def commit_unique_name(self, session: AsyncSession) -> None:
        try:
            await session.commit()
        except IntegrityError as error:
            await session.rollback()
            if _constraint_name(error) == "uq_tags_name_normalized":
                raise TagAlreadyExists() from error
            raise

    async def add_tag(self, tag_data: TagCreateModel, session: AsyncSession) -> CatalogTag:
        tag = CatalogTag(name=tag_data.name)
        session.add(tag)
        await self.commit_unique_name(session)
        await session.refresh(tag)
        return tag

    async def linked_book_uids(self, tag_uid: UUID, session: AsyncSession) -> list[UUID]:
        return list((await session.execute(select(CatalogBookTag.book_id).where(CatalogBookTag.tag_id == tag_uid))).scalars().all())

    async def update_tag(self, tag_uid: UUID, data: TagCreateModel, session: AsyncSession) -> CatalogTag:
        tag = await self.get_tag_for_update(tag_uid, session)
        affected = await self.linked_book_uids(tag_uid, session)
        tag.name = data.name
        queue_invalidation(session, *affected)
        await self.commit_unique_name(session)
        await get_book_detail_cache().invalidate(*affected)
        await session.refresh(tag)
        return tag

    async def delete_tag(self, tag_uid: UUID, session: AsyncSession) -> None:
        await self.get_tag_for_update(tag_uid, session)
        affected = await self.linked_book_uids(tag_uid, session)
        await session.execute(delete(CatalogTag).where(CatalogTag.uid == tag_uid))
        queue_invalidation(session, *affected)
        await session.commit()
        await get_book_detail_cache().invalidate(*affected)


class FavoriteService:
    async def add(self, session: AsyncSession, user: UUID, book: UUID) -> None:
        query = (
            select(CatalogBook.uid, CatalogBook.lifecycle_status)
            .where(CatalogBook.uid == book)
            .with_for_update(read=True, key_share=True)
        )
        row = (await session.execute(query)).one_or_none()
        if row is None or row[1] != BookLifecycleStatus.ACTIVE:
            raise BookNotFound()
        table = CatalogBookFavorite.__table__
        stmt = (
            insert(table)
            .values(user_uid=user, book_uid=book)
            .on_conflict_do_nothing(index_elements=[table.c.user_uid, table.c.book_uid])
        )
        await session.execute(stmt)
        await session.commit()

    async def remove(self, session: AsyncSession, user: UUID, book: UUID) -> None:
        await session.execute(
            delete(CatalogBookFavorite).where(
                CatalogBookFavorite.user_uid == user,
                CatalogBookFavorite.book_uid == book,
            )
        )
        await session.commit()

    async def page(self, session: AsyncSession, user: UUID, page: int, size: int) -> FavoritePage:
        query = (
            select(CatalogBook, CatalogBookFavorite.created_at)
            .join(CatalogBookFavorite, CatalogBookFavorite.book_uid == CatalogBook.uid)
            .where(
                CatalogBookFavorite.user_uid == user,
                CatalogBook.lifecycle_status == BookLifecycleStatus.ACTIVE,
            )
            .options(lazyload(CatalogBook.reviews), lazyload(CatalogBook.tags))
            .order_by(CatalogBookFavorite.created_at.desc(), CatalogBookFavorite.book_uid.desc())
            .offset((page - 1) * size)
            .limit(size + 1)
        )
        results = (await session.execute(query)).all()
        return FavoritePage(
            items=[FavoriteItem(book=book, favorited_at=created) for book, created in results[:size]],
            page=page,
            page_size=size,
            has_next=len(results) > size,
        )
