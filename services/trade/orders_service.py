"""Order & payment service preserving local trade_db transactions (M2 boundary; M3 Saga not started)."""

from __future__ import annotations

from datetime import datetime, timedelta
from hashlib import sha256
from hmac import digest
from uuid import UUID, uuid4

from sqlalchemy import DateTime, func, literal_column, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from bt_common.auth_verify import AuthenticatedActor, require_owner_or_admin
from bt_common.errors import (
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
from bt_common.telemetry import emit

from .flash.inventory import settle_flash_reservation
from .models import (
    BookCatalogProjection,
    ListingStatus,
    OrderStatus,
    TradeListing,
    TradeOrder,
    TradeOrderItem,
    TradeOrderPayment,
)
from .schemas import (
    MAX_ORDER_PAGE,
    OrderCreateModel,
    OrderItemModel,
    OrderModel,
    OrderPage,
    PaymentReceipt,
    SimulatedPaymentModel,
)

ORDER_TTL = timedelta(minutes=15)
ORDERS_WITH_ITEMS = select(TradeOrder, TradeOrderItem).join(
    TradeOrderItem, TradeOrderItem.order_uid == TradeOrder.uid
)
LOCKED_ORDERS = ORDERS_WITH_ITEMS.with_for_update(of=TradeOrder).execution_options(populate_existing=True)


def request_fingerprint(data: OrderCreateModel) -> str:
    return sha256(f"{data.listing_uid}:{data.quantity}".encode("ascii")).hexdigest()


def payment_signature(data: SimulatedPaymentModel, secret: str) -> str:
    message = f"{data.order_uid}:{data.txn_id}:{data.amount_cents}".encode("ascii")
    return digest(secret.encode("utf-8"), message, "sha256").hex()


def payment_receipt(payment: TradeOrderPayment, data: SimulatedPaymentModel) -> PaymentReceipt:
    if payment.order_uid != data.order_uid or payment.amount_cents != data.amount_cents:
        raise PaymentTxnConflict()
    return PaymentReceipt.model_validate(payment)


def needs_cancellation(status: str) -> bool:
    if status == OrderStatus.CANCELLED:
        return False
    if status != OrderStatus.PENDING_PAYMENT:
        raise OrderStateConflict()
    return True


def order_response(order: TradeOrder, item: TradeOrderItem) -> OrderModel:
    return OrderModel(
        uid=order.uid,
        buyer_uid=order.buyer_uid,
        status=order.status,
        flash_activity_uid=order.flash_activity_uid,
        created_at=order.created_at,
        update_at=order.update_at,
        expires_at=order.expires_at,
        item=OrderItemModel.model_validate(item),
    )


class OrderService:
    async def create_order(
        self, data: OrderCreateModel, key: str, session: AsyncSession, *, actor: AuthenticatedActor
    ) -> tuple[OrderModel, bool]:
        fingerprint = request_fingerprint(data)
        order_uid = uuid4()
        created_at = func.statement_timestamp(type_=DateTime(timezone=True))
        claim = (
            insert(TradeOrder.__table__)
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
            .returning(TradeOrder.uid, TradeOrder.created_at, TradeOrder.update_at, TradeOrder.expires_at)
        )
        connection = await session.connection()
        claimed = (await connection.execute(claim)).one_or_none()
        if claimed is None:
            query = ORDERS_WITH_ITEMS.where(TradeOrder.buyer_uid == actor.uid, TradeOrder.idempotency_key == key)
            existing, item = (await session.execute(query)).one()
            if existing.request_hash != fingerprint:
                raise IdempotencyConflict()
            emit("order.replay", service="trade", order_id=existing.uid, lane="ordinary")
            return order_response(existing, item), False

        item = await self.reserve_item(order_uid, data, session, buyer_uid=actor.uid)
        session.add(item)
        await session.flush()
        order = TradeOrder(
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
        emit("order.committed", service="trade", order_id=order.uid, lane="ordinary")
        return result, True

    async def reserve_item(
        self, order_uid: UUID, data: OrderCreateModel, session: AsyncSession, *, buyer_uid: UUID
    ) -> TradeOrderItem:
        listings = TradeListing.__table__.c
        books = BookCatalogProjection.__table__.c
        reserve = (
            update(TradeListing.__table__)
            .where(
                listings.uid == data.listing_uid,
                listings.book_uid == books.book_uid,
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
            query = select(TradeListing.seller_uid, TradeListing.status).where(TradeListing.uid == data.listing_uid)
            listing = (await session.execute(query)).one_or_none()
            if listing is None:
                raise ListingNotFound()
            if listing.seller_uid == buyer_uid:
                raise SelfPurchase()
            if listing.status != ListingStatus.ACTIVE:
                raise ListingInactive()
            raise InsufficientStock()

        return TradeOrderItem(
            order_uid=order_uid,
            listing_uid=data.listing_uid,
            book_uid=snapshot.book_uid,
            seller_uid=snapshot.seller_uid,
            book_title=snapshot.title,
            unit_price_cents=snapshot.price_cents,
            quantity=data.quantity,
            total_cents=snapshot.price_cents * data.quantity,
        )

    async def get_buyer_orders(
        self, buyer_uid: UUID, page: int, page_size: int, session: AsyncSession
    ) -> OrderPage:
        query = (
            ORDERS_WITH_ITEMS.where(TradeOrder.buyer_uid == buyer_uid)
            .order_by(TradeOrder.created_at.desc(), TradeOrder.uid.desc())
            .offset((page - 1) * page_size)
            .limit(page_size + 1)
        )
        rows = (await session.execute(query)).all()
        return OrderPage(
            items=[order_response(order, item) for order, item in rows[:page_size]],
            page=page,
            page_size=page_size,
            has_next=page < MAX_ORDER_PAGE and len(rows) > page_size,
        )

    async def get_order(self, uid: UUID, session: AsyncSession, *, actor: AuthenticatedActor) -> OrderModel:
        row = (await session.execute(ORDERS_WITH_ITEMS.where(TradeOrder.uid == uid))).one_or_none()
        if row is None:
            raise OrderNotFound()
        order, item = row
        require_owner_or_admin(actor, order.buyer_uid)
        return order_response(order, item)

    async def cancel_order(self, uid: UUID, session: AsyncSession, *, actor: AuthenticatedActor) -> OrderModel:
        query = LOCKED_ORDERS.where(TradeOrder.uid == uid, TradeOrder.buyer_uid == actor.uid)
        row = (await session.execute(query)).one_or_none()
        if row is None:
            existing = (await session.execute(select(TradeOrder.uid).where(TradeOrder.uid == uid))).scalar_one_or_none()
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

    async def cancel_locked_order(self, order: TradeOrder, item: TradeOrderItem, session: AsyncSession) -> None:
        cancelled_at = await self.settle_reservation(order, item, session, return_stock=True)
        order.status = OrderStatus.CANCELLED
        order.update_at = cancelled_at
        await session.flush()

    async def cancel_next_expired(self, session: AsyncSession) -> float | None:
        query = (
            LOCKED_ORDERS.where(
                TradeOrder.status == literal_column("'PENDING_PAYMENT'"),
                TradeOrder.expires_at <= func.statement_timestamp(),
            )
            .order_by(TradeOrder.expires_at, TradeOrder.uid)
            .limit(1)
            .with_for_update(of=TradeOrder, skip_locked=True)
        )
        row = (await session.execute(query)).one_or_none()
        if row is None:
            return None
        order, item = row
        await self.cancel_locked_order(order, item, session)
        delay = (order.update_at - order.expires_at).total_seconds()
        await session.commit()
        return delay

    async def settle_reservation(
        self, order: TradeOrder, item: TradeOrderItem, session: AsyncSession, *, return_stock: bool
    ) -> datetime:
        if order.flash_activity_uid is not None:
            return await settle_flash_reservation(session, order.flash_activity_uid, item, return_stock=return_stock)
        listings = TradeListing.__table__.c
        changes = {
            "reserved_stock": listings.reserved_stock - item.quantity,
            "update_at": func.clock_timestamp(),
        }
        if return_stock:
            changes["stock"] = listings.stock + item.quantity
        release = (
            update(TradeListing.__table__)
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
        row = (await session.execute(LOCKED_ORDERS.where(TradeOrder.uid == data.order_uid))).one_or_none()
        if row is None:
            raise OrderNotFound()
        order, item = row

        prior = await session.get(TradeOrderPayment, data.txn_id)
        if prior is not None:
            return payment_receipt(prior, data)
        if order.status != OrderStatus.PENDING_PAYMENT:
            raise OrderStateConflict()
        now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
        if now >= order.expires_at:
            raise OrderExpired()
        if data.amount_cents != item.total_cents:
            raise PaymentAmountMismatch()

        claim = (
            insert(TradeOrderPayment.__table__)
            .values(
                txn_id=data.txn_id,
                order_uid=data.order_uid,
                amount_cents=data.amount_cents,
                paid_at=now,
            )
            .on_conflict_do_nothing(index_elements=[TradeOrderPayment.txn_id])
            .returning(TradeOrderPayment.txn_id)
        )
        connection = await session.connection()
        if (await connection.execute(claim)).scalar_one_or_none() is None:
            existing_pay = await session.get_one(TradeOrderPayment, data.txn_id)
            return payment_receipt(existing_pay, data)

        paid_at = await self.settle_reservation(order, item, session, return_stock=False)
        if paid_at >= order.expires_at:
            raise OrderExpired()
        await connection.execute(
            update(TradeOrderPayment.__table__)
            .where(TradeOrderPayment.txn_id == data.txn_id)
            .values(paid_at=paid_at)
        )
        order.status = OrderStatus.PAID
        order.update_at = paid_at
        await session.flush()
        payment = await session.get_one(TradeOrderPayment, data.txn_id)
        receipt = payment_receipt(payment, data)
        await session.commit()
        return receipt
