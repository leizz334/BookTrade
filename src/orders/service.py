from datetime import UTC, datetime, timedelta
from hashlib import sha256
from uuid import UUID, uuid4

from sqlalchemy import update
from sqlalchemy.dialects.postgresql import insert
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth.dependencies import require_owner_or_admin
from src.db.models import Book, Listing, ListingStatus, Order, OrderItem, OrderStatus, User
from src.errors import (
    IdempotencyConflict,
    InsufficientStock,
    ListingInactive,
    ListingNotFound,
    OrderNotFound,
    SelfPurchase,
)

from .schemas import MAX_ORDER_PAGE, OrderCreateModel, OrderItemModel, OrderModel, OrderPage


ORDER_TTL = timedelta(minutes=15)
ORDERS_WITH_ITEMS = select(Order, OrderItem).join(OrderItem, OrderItem.order_uid == Order.uid)


def request_fingerprint(data: OrderCreateModel) -> str:
    return sha256(f"{data.listing_uid}:{data.quantity}".encode("ascii")).hexdigest()


def order_response(order: Order, item: OrderItem) -> OrderModel:
    return OrderModel(
        uid=order.uid, buyer_uid=order.buyer_uid, status=order.status,
        created_at=order.created_at, update_at=order.update_at, expires_at=order.expires_at,
        item=OrderItemModel.model_validate(item),
    )


class OrderService:
    async def create_order(
        self, data: OrderCreateModel, key: str, session: AsyncSession, *, actor: User,
    ) -> tuple[OrderModel, bool]:
        fingerprint = request_fingerprint(data)
        now = datetime.now(UTC)
        order = Order(
            uid=uuid4(), buyer_uid=actor.uid, idempotency_key=key, request_hash=fingerprint,
            status=OrderStatus.PENDING_PAYMENT, created_at=now, update_at=now, expires_at=now + ORDER_TTL,
        )
        claim = (
            insert(Order.__table__)
            .values(**order.model_dump())
            .on_conflict_do_nothing(constraint="uq_orders_buyer_idempotency_key")
            .returning(Order.uid)
        )
        # Claim the buyer's key before touching stock. A competing insert waits for this transaction.
        connection = await session.connection()
        if (await connection.execute(claim)).scalar_one_or_none() is None:
            query = ORDERS_WITH_ITEMS.where(Order.buyer_uid == actor.uid, Order.idempotency_key == key)
            existing, item = (await session.exec(query)).one()
            if existing.request_hash != fingerprint:
                raise IdempotencyConflict()
            return order_response(existing, item), False

        item = await self.reserve_item(order.uid, data, session, buyer_uid=actor.uid)
        session.add(item)
        await session.flush()
        result = order_response(order, item)
        await session.commit()
        return result, True

    async def reserve_item(
        self, order_uid: UUID, data: OrderCreateModel, session: AsyncSession, *, buyer_uid: UUID,
    ) -> OrderItem:
        listings = Listing.__table__.c
        books = Book.__table__.c
        reserve = (
            update(Listing.__table__)
            .where(
                listings.uid == data.listing_uid,
                listings.book_uid == books.uid,
                listings.status == ListingStatus.ACTIVE,
                listings.seller_uid != buyer_uid,
                listings.stock >= data.quantity,
            )
            .values(
                stock=listings.stock - data.quantity,
                reserved_stock=listings.reserved_stock + data.quantity,
                update_at=datetime.now(UTC),
            )
            .returning(listings.book_uid, listings.seller_uid, listings.price_cents, books.title)
        )
        connection = await session.connection()
        snapshot = (await connection.execute(reserve)).one_or_none()
        if snapshot is None:
            query = select(Listing.seller_uid, Listing.status).where(Listing.uid == data.listing_uid)
            listing = (await session.exec(query)).one_or_none()
            if listing is None:
                raise ListingNotFound()
            if listing.seller_uid == buyer_uid:
                raise SelfPurchase()
            if listing.status != ListingStatus.ACTIVE:
                raise ListingInactive()
            raise InsufficientStock()

        return OrderItem(
            order_uid=order_uid, listing_uid=data.listing_uid,
            book_uid=snapshot.book_uid, seller_uid=snapshot.seller_uid, book_title=snapshot.title,
            unit_price_cents=snapshot.price_cents, quantity=data.quantity,
            total_cents=snapshot.price_cents * data.quantity,
        )

    async def get_buyer_orders(
        self, buyer_uid: UUID, page: int, page_size: int, session: AsyncSession,
    ) -> OrderPage:
        query = (
            ORDERS_WITH_ITEMS.where(Order.buyer_uid == buyer_uid)
            .order_by(Order.created_at.desc(), Order.uid.desc())
            .offset((page - 1) * page_size)
            .limit(page_size + 1)
        )
        rows = (await session.exec(query)).all()
        return OrderPage(
            items=[order_response(order, item) for order, item in rows[:page_size]],
            page=page, page_size=page_size,
            has_next=page < MAX_ORDER_PAGE and len(rows) > page_size,
        )

    async def get_order(self, uid: UUID, session: AsyncSession, *, actor: User) -> OrderModel:
        row = (await session.exec(ORDERS_WITH_ITEMS.where(Order.uid == uid))).one_or_none()
        if row is None:
            raise OrderNotFound()
        order, item = row
        require_owner_or_admin(actor, order.buyer_uid)
        return order_response(order, item)
