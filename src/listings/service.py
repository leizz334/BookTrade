from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy.exc import IntegrityError
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth.dependencies import require_owner_or_admin
from src.db.models import Book, Listing, ListingStatus, User
from src.errors import (
    BookNotFound,
    InsufficientStock,
    ListingAlreadyActive,
    ListingInactive,
    ListingNotFound,
    StockLimitExceeded,
)

from .schemas import MAX_INTEGER, MAX_LISTING_PAGE, ListingCreateModel, ListingPage, ListingPriceModel


def adjusted_stock(available: int, delta: int, *, reserved: int = 0) -> int:
    result = available + delta
    if result < 0:
        raise InsufficientStock()
    if result + reserved > MAX_INTEGER:
        raise StockLimitExceeded()
    return result


class ListingService:
    async def create_listing(
        self, data: ListingCreateModel, session: AsyncSession, *, actor: User,
    ) -> Listing:
        # Serialize creation against a concurrent deletion of the referenced book.
        book = select(Book.uid).where(Book.uid == data.book_uid).with_for_update(read=True, key_share=True)
        if (await session.exec(book)).one_or_none() is None:
            raise BookNotFound()

        listing = Listing(**data.model_dump(), seller_uid=actor.uid)
        session.add(listing)
        try:
            await session.commit()
        except IntegrityError as error:
            await session.rollback()
            if getattr(error.orig.__cause__, "constraint_name", None) == "uq_listings_active_seller_book":
                raise ListingAlreadyActive() from error
            raise
        return listing

    async def get_active_listing(self, uid: UUID, session: AsyncSession) -> Listing:
        query = select(Listing).where(Listing.uid == uid, Listing.status == ListingStatus.ACTIVE)
        listing = (await session.exec(query)).one_or_none()
        if listing is None:
            raise ListingNotFound()
        return listing

    async def get_seller_listings(
        self, seller_uid: UUID, page: int, page_size: int, session: AsyncSession,
    ) -> ListingPage:
        query = (
            select(Listing)
            .where(Listing.seller_uid == seller_uid)
            .order_by(Listing.created_at.desc(), Listing.uid.desc())
            .offset((page - 1) * page_size)
            .limit(page_size + 1)
        )
        listings = (await session.exec(query)).all()
        return ListingPage(
            items=listings[:page_size], page=page, page_size=page_size,
            has_next=page < MAX_LISTING_PAGE and len(listings) > page_size,
        )

    async def lock_listing_for_management(
        self, uid: UUID, session: AsyncSession, *, actor: User,
    ) -> Listing:
        listing = await session.get(Listing, uid, with_for_update=True, populate_existing=True)
        if listing is None:
            raise ListingNotFound()
        require_owner_or_admin(actor, listing.seller_uid)
        return listing

    async def update_price(
        self, uid: UUID, data: ListingPriceModel, session: AsyncSession, *, actor: User,
    ) -> Listing:
        listing = await self.lock_listing_for_management(uid, session, actor=actor)
        if listing.price_cents != data.price_cents:
            listing.price_cents = data.price_cents
            listing.update_at = datetime.now(UTC)
        await session.commit()
        return listing

    async def deactivate(self, uid: UUID, session: AsyncSession, *, actor: User) -> Listing:
        listing = await self.lock_listing_for_management(uid, session, actor=actor)
        if listing.status == ListingStatus.ACTIVE:
            listing.status = ListingStatus.INACTIVE
            listing.update_at = datetime.now(UTC)
        await session.commit()
        return listing

    async def adjust_stock(
        self, uid: UUID, delta: int, session: AsyncSession, *, actor: User,
    ) -> Listing:
        listing = await self.lock_listing_for_management(uid, session, actor=actor)
        if listing.status != ListingStatus.ACTIVE:
            raise ListingInactive()
        # Apply the delta to available units while holding the same row lock as other stock writers.
        listing.stock = adjusted_stock(listing.stock, delta, reserved=listing.reserved_stock)
        listing.update_at = datetime.now(UTC)
        await session.commit()
        return listing
