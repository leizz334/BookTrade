"""Thin projection-backed OrderService & FlashSaleService bridge for compat-api in BT3-M1-T3."""

from __future__ import annotations

from uuid import UUID

from sqlalchemy import func, select, update
from sqlmodel.ext.asyncio.session import AsyncSession

from src.db.models import Listing, ListingStatus, OrderItem
from src.errors import InsufficientStock, ListingInactive, ListingNotFound, SelfPurchase
from src.orders.schemas import OrderCreateModel
from src.orders.service import OrderService

from .projections import BookCatalogProjection


class ProjectionOrderService(OrderService):
    """Reads book_title snapshot from local book_catalog_projection (zero cross-DB access)."""

    async def reserve_item(
        self, order_uid: UUID, data: OrderCreateModel, session: AsyncSession, *, buyer_uid: UUID
    ) -> OrderItem:
        listings = Listing.__table__.c
        books = BookCatalogProjection.__table__.c
        reserve = (
            update(Listing.__table__)
            .where(
                listings.uid == data.listing_uid,
                listings.book_uid == books.book_uid,
                books.deletion_barrier.is_(False),
                listings.status == ListingStatus.ACTIVE,
                listings.seller_uid != buyer_uid,
                listings.stock >= data.quantity,
            )
            .values(
                stock=listings.stock - data.quantity,
                reserved_stock=listings.reserved_stock + data.quantity,
                update_at=func.clock_timestamp(),
            )
            .returning(listings.book_uid, listings.seller_uid, listings.price_cents, books.title)
        )
        connection = await session.connection()
        snapshot = (await connection.execute(reserve)).one_or_none()
        if snapshot is None:
            query = select(Listing.seller_uid, Listing.status).where(Listing.uid == data.listing_uid)
            listing = (await session.execute(query)).one_or_none()
            if listing is None:
                raise ListingNotFound()
            if listing[0] == buyer_uid:
                raise SelfPurchase()
            if listing[1] != ListingStatus.ACTIVE:
                raise ListingInactive()
            raise InsufficientStock()

        return OrderItem(
            order_uid=order_uid,
            listing_uid=data.listing_uid,
            book_uid=snapshot.book_uid,
            seller_uid=snapshot.seller_uid,
            book_title=snapshot.title,
            unit_price_cents=snapshot.price_cents,
            quantity=data.quantity,
            total_cents=snapshot.price_cents * data.quantity,
        )
