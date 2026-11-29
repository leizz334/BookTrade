from datetime import datetime, timedelta
from hashlib import sha256
from hmac import digest
from uuid import UUID, uuid4

from sqlalchemy import DateTime, func, literal_column, update
from sqlalchemy.dialects.postgresql import insert
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth.dependencies import require_owner_or_admin
from src.db.models import Book, Listing, ListingStatus, Order, OrderItem, OrderPayment, OrderStatus, User
from src.flash_sales.inventory import settle_flash_reservation
from src.observability.telemetry import ORDERS, emit
from src.errors import (
    IdempotencyConflict,
    InsufficientPermission,
    InsufficientStock,
    ListingInactive,
    ListingNotFound,
    OrderExpired,
    OrderNotFound,
    OrderStateConflict,
    PaymentAmountMismatch,
    PaymentTxnConflict,
    SelfPurchase,
)

from .schemas import (
    MAX_ORDER_PAGE, OrderCreateModel, OrderItemModel, OrderModel, OrderPage, PaymentReceipt, SimulatedPaymentModel,
)


ORDER_TTL = timedelta(minutes=15)
ORDERS_WITH_ITEMS = select(Order, OrderItem).join(OrderItem, OrderItem.order_uid == Order.uid)
LOCKED_ORDERS = ORDERS_WITH_ITEMS.with_for_update(of=Order).execution_options(populate_existing=True)


def request_fingerprint(data: OrderCreateModel) -> str:
    return sha256(f"{data.listing_uid}:{data.quantity}".encode("ascii")).hexdigest()


def payment_signature(data: SimulatedPaymentModel, secret: str) -> str:
    message = f"{data.order_uid}:{data.txn_id}:{data.amount_cents}".encode("ascii")
    return digest(secret.encode("utf-8"), message, "sha256").hex()


def payment_receipt(payment: OrderPayment, data: SimulatedPaymentModel) -> PaymentReceipt:
    if payment.order_uid != data.order_uid or payment.amount_cents != data.amount_cents:
        raise PaymentTxnConflict()
    return PaymentReceipt.model_validate(payment)


def needs_cancellation(status: str) -> bool:
    if status == OrderStatus.CANCELLED:
        return False
    if status != OrderStatus.PENDING_PAYMENT:
        raise OrderStateConflict()
    return True


def order_response(order: Order, item: OrderItem) -> OrderModel:
    return OrderModel(
        uid=order.uid, buyer_uid=order.buyer_uid, status=order.status, flash_activity_uid=order.flash_activity_uid,
        created_at=order.created_at, update_at=order.update_at, expires_at=order.expires_at,
        item=OrderItemModel.model_validate(item),
    )


class OrderService:
    async def create_order(
        self, data: OrderCreateModel, key: str, session: AsyncSession, *, actor: User,
    ) -> tuple[OrderModel, bool]:
        fingerprint = request_fingerprint(data)
        order_uid = uuid4()
        # Use PostgreSQL's clock so creation, cancellation, and expiry compare against one time source.
        created_at = func.statement_timestamp(type_=DateTime(timezone=True))
        claim = (
            insert(Order.__table__)
            .values(
                uid=order_uid,
                buyer_uid=actor.uid,
                idempotency_key=key,
                request_hash=fingerprint,
                status=OrderStatus.PENDING_PAYMENT,
                created_at=created_at,
                update_at=created_at,
                expires_at=created_at + ORDER_TTL,
            )
            .on_conflict_do_nothing(constraint="uq_orders_buyer_idempotency_key")
            .returning(Order.uid, Order.created_at, Order.update_at, Order.expires_at)
        )
        # Claim the buyer's key before touching stock. A competing insert waits for this transaction.
        connection = await session.connection()
        claimed = (await connection.execute(claim)).one_or_none()
        if claimed is None:
            query = ORDERS_WITH_ITEMS.where(Order.buyer_uid == actor.uid, Order.idempotency_key == key)
            existing, item = (await session.exec(query)).one()
            if existing.request_hash != fingerprint:
                raise IdempotencyConflict()
            emit("order.replay", order_id=existing.uid, lane="ordinary")
            return order_response(existing, item), False

        item = await self.reserve_item(order_uid, data, session, buyer_uid=actor.uid)
        session.add(item)
        await session.flush()
        order = Order(
            uid=claimed.uid,
            buyer_uid=actor.uid,
            idempotency_key=key,
            request_hash=fingerprint,
            status=OrderStatus.PENDING_PAYMENT,
            created_at=claimed.created_at,
            update_at=claimed.update_at,
            expires_at=claimed.expires_at,
        )
        result = order_response(order, item)
        await session.commit()
        ORDERS.labels("ordinary").inc()
        emit("order.committed", order_id=order.uid, lane="ordinary")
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
                update_at=func.clock_timestamp(),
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

    async def cancel_order(self, uid: UUID, session: AsyncSession, *, actor: User) -> OrderModel:
        # Lock the order before inspecting its state or touching the listing's reservation.
        query = LOCKED_ORDERS.where(Order.uid == uid, Order.buyer_uid == actor.uid)
        row = (await session.exec(query)).one_or_none()
        if row is None:
            existing = (await session.exec(select(Order.uid).where(Order.uid == uid))).one_or_none()
            if existing is None:
                raise OrderNotFound()
            raise InsufficientPermission()

        order, item = row
        if not needs_cancellation(order.status):
            return order_response(order, item)

        await self.cancel_locked_order(order, item, session)
        result = order_response(order, item)
        await session.commit()
        return result

    async def cancel_locked_order(self, order: Order, item: OrderItem, session: AsyncSession) -> None:
        cancelled_at = await self.settle_reservation(order, item, session, return_stock=True)
        order.status = OrderStatus.CANCELLED
        order.update_at = cancelled_at
        await session.flush()

    async def cancel_next_expired(self, session: AsyncSession) -> float | None:
        query = (
            LOCKED_ORDERS.where(
                Order.status == literal_column("'PENDING_PAYMENT'"),
                Order.expires_at <= func.statement_timestamp(),
            )
            .order_by(Order.expires_at, Order.uid)
            .limit(1)
            .with_for_update(of=Order, skip_locked=True)
        )
        row = (await session.exec(query)).one_or_none()
        if row is None:
            return None
        order, item = row
        await self.cancel_locked_order(order, item, session)
        delay = (order.update_at - order.expires_at).total_seconds()
        await session.commit()
        return delay

    async def settle_reservation(
        self, order: Order, item: OrderItem, session: AsyncSession, *, return_stock: bool,
    ) -> datetime:
        if order.flash_activity_uid is not None:
            return await settle_flash_reservation(session, order.flash_activity_uid, item, return_stock=return_stock)
        listings = Listing.__table__.c
        changes = {
            "reserved_stock": listings.reserved_stock - item.quantity,
            "update_at": func.clock_timestamp(),
        }
        if return_stock:
            changes["stock"] = listings.stock + item.quantity
        release = (
            update(Listing.__table__)
            .where(listings.uid == item.listing_uid, listings.reserved_stock >= item.quantity)
            .values(**changes)
            .returning(func.clock_timestamp())
        )
        connection = await session.connection()
        updated_at = (await connection.execute(release)).scalar_one_or_none()
        if updated_at is None:
            raise RuntimeError("Order reservation does not match listing inventory")
        return updated_at

    async def confirm_payment(self, data: SimulatedPaymentModel, session: AsyncSession) -> PaymentReceipt:
        row = (await session.exec(LOCKED_ORDERS.where(Order.uid == data.order_uid))).one_or_none()
        if row is None:
            raise OrderNotFound()
        order, item = row

        prior = await session.get(OrderPayment, data.txn_id)
        if prior is not None:
            return payment_receipt(prior, data)
        if order.status != OrderStatus.PENDING_PAYMENT:
            raise OrderStateConflict()
        now = (await session.exec(select(func.clock_timestamp()))).one()
        if now >= order.expires_at:
            raise OrderExpired()
        if data.amount_cents != item.total_cents:
            raise PaymentAmountMismatch()

        payment = OrderPayment(**data.model_dump(), paid_at=now)
        claim = (
            insert(OrderPayment.__table__)
            .values(**payment.model_dump())
            .on_conflict_do_nothing(index_elements=[OrderPayment.txn_id])
            .returning(OrderPayment.txn_id)
        )
        connection = await session.connection()
        if (await connection.execute(claim)).scalar_one_or_none() is None:
            # A payment for a different order may have claimed this transaction ID concurrently.
            return payment_receipt(await session.get_one(OrderPayment, data.txn_id), data)

        paid_at = await self.settle_reservation(order, item, session, return_stock=False)
        # A callback can cross the deadline while waiting for transaction or inventory locks.
        if paid_at >= order.expires_at:
            raise OrderExpired()
        await connection.execute(
            update(OrderPayment.__table__).where(OrderPayment.txn_id == data.txn_id).values(paid_at=paid_at)
        )
        payment.paid_at = paid_at
        order.status = OrderStatus.PAID
        order.update_at = paid_at
        await session.flush()
        receipt = payment_receipt(payment, data)
        await session.commit()
        return receipt
