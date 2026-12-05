"""Listings domain service backed exclusively by trade_db + local read projections."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from bt_common.auth_verify import AuthenticatedActor, require_owner_or_admin
from bt_common.errors import (
    BookNotFound,
    InsufficientStock,
    ListingAlreadyActive,
    ListingInactive,
    ListingNotFound,
    StockLimitExceeded,
)
from bt_common.http_client import InternalHTTPClient

from .models import BookCatalogProjection, ListingStatus, SellerProjection, TradeListing
from .projections import (
    fetch_book_snapshot,
    fetch_seller_snapshot,
    projection_to_book_model,
    upsert_book_projection,
    upsert_seller_projection,
)
from .schemas import (
    MAX_INTEGER,
    MAX_LISTING_PAGE,
    ListingCreateModel,
    ListingModel,
    ListingPage,
    ListingPriceModel,
    PublicListingModel,
    PublicListingPage,
    PublicListingQuery,
)

PUBLIC_LISTINGS = (
    select(TradeListing, BookCatalogProjection, SellerProjection.username)
    .join(BookCatalogProjection, BookCatalogProjection.book_uid == TradeListing.book_uid)
    .join(SellerProjection, SellerProjection.user_uid == TradeListing.seller_uid)
    .where(TradeListing.status == ListingStatus.ACTIVE)
)


def listing_with_context(row) -> PublicListingModel:
    listing, book_proj, username = row
    return PublicListingModel(
        **ListingModel.model_validate(listing).model_dump(),
        book=projection_to_book_model(book_proj),
        seller_username=username,
    )


def adjusted_stock(available: int, delta: int, *, reserved: int = 0) -> int:
    result = available + delta
    if result < 0:
        raise InsufficientStock()
    if result + reserved > MAX_INTEGER:
        raise StockLimitExceeded()
    return result


def _constraint_name(error: IntegrityError) -> str | None:
    orig = getattr(error, "orig", None)
    cause = getattr(orig, "__cause__", None)
    return getattr(cause, "constraint_name", None) or getattr(orig, "constraint_name", None)


class ListingService:
    async def create_listing(
        self,
        data: ListingCreateModel,
        session: AsyncSession,
        *,
        actor: AuthenticatedActor,
        catalog_client: InternalHTTPClient,
        auth_client: InternalHTTPClient,
    ) -> TradeListing:
        """Create a listing serialized against Catalog's deletion barrier row lock.

        Pulls missing book/seller projections once over frozen internal HTTP RPCs BEFORE
        acquiring the trade_db projection row lock (never holds DB locks across HTTP).
        """
        existing_book = await session.get(BookCatalogProjection, data.book_uid)
        need_book_pull = existing_book is None or existing_book.source_version == 0
        book_barriered = existing_book is not None and existing_book.deletion_barrier
        existing_seller = await session.get(SellerProjection, actor.uid)
        need_seller_pull = existing_seller is None
        await session.rollback()

        if book_barriered:
            raise BookNotFound()

        fetched_book = await fetch_book_snapshot(catalog_client, data.book_uid) if need_book_pull else None
        fetched_seller = await fetch_seller_snapshot(auth_client, actor.uid) if need_seller_pull else None

        if fetched_book is not None:
            await upsert_book_projection(session, fetched_book, allow_equal_version=False)
        if fetched_seller is not None:
            await upsert_seller_projection(session, fetched_seller, allow_equal_version=False)

        # Serialize listing insertion against concurrent deletion barrier on book_catalog_projection row lock!
        locked_book = (
            await session.execute(
                select(BookCatalogProjection)
                .where(BookCatalogProjection.book_uid == data.book_uid)
                .with_for_update(read=True, key_share=True)
            )
        ).scalar_one_or_none()
        if locked_book is None or locked_book.deletion_barrier or locked_book.deleted_at is not None:
            await session.rollback()
            raise BookNotFound()

        listing = TradeListing(**data.model_dump(), seller_uid=actor.uid)
        session.add(listing)
        try:
            await session.commit()
        except IntegrityError as error:
            await session.rollback()
            if _constraint_name(error) == "uq_listings_active_seller_book":
                raise ListingAlreadyActive() from error
            raise
        await session.refresh(listing)
        return listing

    async def get_active_listing(self, uid: UUID, session: AsyncSession) -> TradeListing:
        query = select(TradeListing).where(TradeListing.uid == uid, TradeListing.status == ListingStatus.ACTIVE)
        listing = (await session.execute(query)).scalar_one_or_none()
        if listing is None:
            raise ListingNotFound()
        return listing

    async def get_public_listing(self, uid: UUID, session: AsyncSession) -> PublicListingModel:
        row = (await session.execute(PUBLIC_LISTINGS.where(TradeListing.uid == uid))).one_or_none()
        if row is None:
            raise ListingNotFound()
        return listing_with_context(row)

    async def get_public_page(self, query: PublicListingQuery, session: AsyncSession) -> PublicListingPage:
        """Single-query public listing browse/search/filter/sort/paging using local projections."""
        statement = PUBLIC_LISTINGS
        if query.book_uid is not None:
            statement = statement.where(TradeListing.book_uid == query.book_uid)
        if query.q is not None:
            statement = statement.where(
                or_(
                    BookCatalogProjection.title.icontains(query.q, autoescape=True),
                    BookCatalogProjection.author.icontains(query.q, autoescape=True),
                    BookCatalogProjection.isbn.icontains(query.q, autoescape=True),
                )
            )
        if query.in_stock is not None:
            statement = statement.where(TradeListing.stock > 0 if query.in_stock else TradeListing.stock == 0)
        if query.max_price_cents is not None:
            statement = statement.where(TradeListing.price_cents <= query.max_price_cents)
        order = {
            "latest": TradeListing.created_at.desc(),
            "price_asc": TradeListing.price_cents.asc(),
            "price_desc": TradeListing.price_cents.desc(),
        }
        statement = (
            statement.order_by(order[query.sort], TradeListing.uid.desc())
            .offset((query.page - 1) * query.page_size)
            .limit(query.page_size + 1)
        )
        rows = (await session.execute(statement)).all()
        return PublicListingPage(
            items=[listing_with_context(row) for row in rows[: query.page_size]],
            page=query.page,
            page_size=query.page_size,
            has_next=query.page < MAX_LISTING_PAGE and len(rows) > query.page_size,
        )

    async def get_seller_listings(
        self, seller_uid: UUID, page: int, page_size: int, session: AsyncSession
    ) -> ListingPage:
        query = (
            select(TradeListing)
            .where(TradeListing.seller_uid == seller_uid)
            .order_by(TradeListing.created_at.desc(), TradeListing.uid.desc())
            .offset((page - 1) * page_size)
            .limit(page_size + 1)
        )
        listings = (await session.execute(query)).scalars().all()
        return ListingPage(
            items=[ListingModel.model_validate(item) for item in listings[:page_size]],
            page=page,
            page_size=page_size,
            has_next=page < MAX_LISTING_PAGE and len(listings) > page_size,
        )

    async def lock_listing_for_management(
        self, uid: UUID, session: AsyncSession, *, actor: AuthenticatedActor
    ) -> TradeListing:
        listing = await session.get(TradeListing, uid, with_for_update=True, populate_existing=True)
        if listing is None:
            raise ListingNotFound()
        require_owner_or_admin(actor, listing.seller_uid)
        return listing

    async def update_price(
        self, uid: UUID, data: ListingPriceModel, session: AsyncSession, *, actor: AuthenticatedActor
    ) -> TradeListing:
        listing = await self.lock_listing_for_management(uid, session, actor=actor)
        if listing.price_cents != data.price_cents:
            listing.price_cents = data.price_cents
            listing.update_at = datetime.now(UTC)
        await session.commit()
        await session.refresh(listing)
        return listing

    async def deactivate(self, uid: UUID, session: AsyncSession, *, actor: AuthenticatedActor) -> TradeListing:
        listing = await self.lock_listing_for_management(uid, session, actor=actor)
        if listing.status == ListingStatus.ACTIVE:
            listing.status = ListingStatus.INACTIVE
            listing.update_at = datetime.now(UTC)
        await session.commit()
        await session.refresh(listing)
        return listing

    async def adjust_stock(
        self, uid: UUID, delta: int, session: AsyncSession, *, actor: AuthenticatedActor
    ) -> TradeListing:
        listing = await self.lock_listing_for_management(uid, session, actor=actor)
        if listing.status != ListingStatus.ACTIVE:
            raise ListingInactive()
        listing.stock = adjusted_stock(listing.stock, delta, reserved=listing.reserved_stock + listing.flash_stock)
        listing.update_at = datetime.now(UTC)
        await session.commit()
        await session.refresh(listing)
        return listing
