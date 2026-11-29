from datetime import datetime
from uuid import UUID

from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth.dependencies import require_owner_or_admin
from src.books.cache import book_detail_cache
from src.books.invalidation import queue_invalidation
from src.books.service import BookService
from src.db.models import Review, User
from src.errors import BookNotFound, ReviewNotFound

from .schemas import ReviewCreateModel, ReviewUpdateModel

book_service = BookService()


class ReviewService:
    async def add_review_to_book(
        self, book_uid: UUID, review_data: ReviewCreateModel, session: AsyncSession, *, actor: User
    ) -> Review:
        book = await book_service.get_book(book_uid, session, for_update=True)
        if book is None:
            raise BookNotFound()
        review = Review(**review_data.model_dump(), user_uid=actor.uid, book_uid=book.uid)
        session.add(review)
        queue_invalidation(session, review.book_uid)
        await session.commit()
        if review.book_uid is not None:
            await book_detail_cache.invalidate(review.book_uid)
        return review

    async def get_review(self, review_uid: UUID, session: AsyncSession, *, for_update: bool = False) -> Review:
        review = await session.get(Review, review_uid, with_for_update=for_update, populate_existing=for_update)
        if review is None:
            raise ReviewNotFound()
        return review

    async def get_all_reviews(self, session: AsyncSession):
        query = select(Review).order_by(Review.created_at.desc().nulls_last(), Review.uid.desc())
        return (await session.exec(query)).all()

    async def update_review(
        self, review_uid: UUID, data: ReviewUpdateModel, session: AsyncSession, *, actor: User
    ) -> Review:
        review = await self.get_review(review_uid, session, for_update=True)
        require_owner_or_admin(actor, review.user_uid)
        for field, value in data.model_dump(exclude_unset=True).items():
            setattr(review, field, value)
        review.update_at = datetime.now()
        queue_invalidation(session, review.book_uid)
        await session.commit()
        if review.book_uid is not None:
            await book_detail_cache.invalidate(review.book_uid)
        return review

    async def delete_review(self, review_uid: UUID, session: AsyncSession, *, actor: User):
        review = await self.get_review(review_uid, session, for_update=True)
        require_owner_or_admin(actor, review.user_uid)
        book_uid = review.book_uid
        await session.delete(review)
        queue_invalidation(session, book_uid)
        await session.commit()
        if book_uid is not None:
            await book_detail_cache.invalidate(book_uid)
