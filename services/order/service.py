"""Order Service core domain layer (BT3-M3-T1 foundation: read queries, Saga view synthesis, reply Inbox).

BT3-M3-T2 adds sync idempotent reservation RPC & Saga recovery; BT3-M3-T3 adds Pivot payment,
cancellation & automatic expiry adjudication.
"""

from __future__ import annotations

from datetime import timedelta
from hashlib import sha256
from hmac import digest
from uuid import UUID, uuid5

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from bt_common.auth_verify import AuthenticatedActor, require_owner_or_admin
from bt_common.errors import (
    InsufficientStock,
    ListingInactive,
    ListingNotFound,
    OrderNotFound,
    OrderStateConflict,
    PaymentTxnConflict,
    SelfPurchase,
    UpstreamUnavailable,
)
from bt_common.messaging import (
    ROUTING_RESERVATION_COMMITTED,
    ROUTING_RESERVATION_RELEASED,
    MessageEnvelope,
    PermanentMessageError,
)
from bt_common.telemetry import emit

from .models import (
    Order,
    OrderItem,
    OrderPayment,
    OrderViewStatus,
    SagaOperation,
    SagaStatus,
    SagaStep,
    SettlementState,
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
RESERVATION_UUID_NAMESPACE = UUID("8b7f5a3e-6b90-4a93-95c8-64b0f62d50f1")

ORDERS_WITH_ITEMS = select(Order, OrderItem).join(OrderItem, OrderItem.order_uid == Order.uid)
LOCKED_ORDERS = ORDERS_WITH_ITEMS.with_for_update(of=Order).execution_options(populate_existing=True)


def reservation_id_for_order(order_uid: UUID) -> UUID:
    """Deterministic reservation_id bound to order_uid (safe across retries & migrations)."""
    return uuid5(RESERVATION_UUID_NAMESPACE, f"reserve:{order_uid}")


def request_fingerprint(data: OrderCreateModel) -> str:
    return sha256(f"{data.listing_uid}:{data.quantity}".encode("ascii")).hexdigest()


def payment_signature(data: SimulatedPaymentModel, secret: str) -> str:
    message = f"{data.order_uid}:{data.txn_id}:{data.amount_cents}".encode("ascii")
    return digest(secret.encode("utf-8"), message, "sha256").hex()


def payment_receipt(payment: OrderPayment, data: SimulatedPaymentModel) -> PaymentReceipt:
    if payment.order_uid != data.order_uid or payment.amount_cents != data.amount_cents:
        raise PaymentTxnConflict()
    return PaymentReceipt.model_validate(payment)


def order_response(order: Order, item: OrderItem) -> OrderModel:
    return OrderModel(
        uid=order.uid,
        buyer_uid=order.buyer_uid,
        flash_activity_uid=order.flash_activity_uid,
        status=OrderViewStatus(order.status),
        created_at=order.created_at,
        update_at=order.update_at,
        expires_at=order.expires_at,
        item=OrderItemModel.model_validate(item),
        failure_code=None,
    )


def saga_order_view(saga: SagaOperation) -> OrderModel:
    """Synthesize external OrderModel view from an independent saga_operations row when no orders row exists."""
    if saga.status == SagaStatus.IN_FLIGHT:
        view_status = OrderViewStatus.PROCESSING
    elif saga.status == SagaStatus.CANCELLED:
        view_status = OrderViewStatus.CANCELLED
    elif saga.status == SagaStatus.FAILED:
        view_status = OrderViewStatus.FAILED
    elif saga.status == SagaStatus.BLOCKED:
        view_status = OrderViewStatus.PROCESSING
    else:
        view_status = OrderViewStatus.PROCESSING
    return OrderModel(
        uid=saga.order_uid,
        buyer_uid=saga.buyer_uid,
        flash_activity_uid=None,
        status=view_status,
        created_at=saga.created_at,
        update_at=saga.updated_at,
        expires_at=None,
        item=None,
        failure_code=saga.failure_code,
    )


def raise_for_reservation_failure(failure_code: str | None) -> None:
    if failure_code == "LISTING_NOT_FOUND":
        raise ListingNotFound()
    if failure_code == "SELF_PURCHASE":
        raise SelfPurchase()
    if failure_code == "LISTING_INACTIVE":
        raise ListingInactive()
    if failure_code == "INSUFFICIENT_STOCK":
        raise InsufficientStock()
    raise OrderStateConflict()


async def handle_order_reply(session: AsyncSession, envelope: MessageEnvelope) -> None:
    """Transactional Inbox handler for bt3.order.replies (reservation_committed / reservation_released)."""
    payload = envelope.payload
    if envelope.type == ROUTING_RESERVATION_COMMITTED:
        try:
            order_uid = UUID(str(payload["order_uid"]))
            reservation_id = UUID(str(payload["reservation_id"]))
        except (KeyError, ValueError, TypeError) as err:
            raise PermanentMessageError(f"Invalid reservation_committed payload: {err}") from err
        saga = (
            await session.execute(
                select(SagaOperation)
                .where(SagaOperation.order_uid == order_uid, SagaOperation.reservation_id == reservation_id)
                .with_for_update()
            )
        ).scalar_one_or_none()
        if saga is None:
            return
        if saga.settlement_state == SettlementState.COMMITTED:
            return
        now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
        saga.status = SagaStatus.COMPLETED
        saga.step = SagaStep.COMMITTED
        saga.settlement_state = SettlementState.COMMITTED
        saga.next_retry_at = None
        saga.last_error = None
        saga.updated_at = now
        emit("order.saga.committed", service="order", order_id=order_uid, reservation_id=reservation_id)
        return

    if envelope.type == ROUTING_RESERVATION_RELEASED:
        try:
            order_uid = UUID(str(payload["order_uid"]))
            reservation_id = UUID(str(payload["reservation_id"]))
        except (KeyError, ValueError, TypeError) as err:
            raise PermanentMessageError(f"Invalid reservation_released payload: {err}") from err
        saga = (
            await session.execute(
                select(SagaOperation)
                .where(SagaOperation.order_uid == order_uid, SagaOperation.reservation_id == reservation_id)
                .with_for_update()
            )
        ).scalar_one_or_none()
        if saga is None:
            return
        if saga.settlement_state == SettlementState.RELEASED:
            return
        now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
        existing_order = await session.get(Order, order_uid)
        saga.status = SagaStatus.COMPLETED if existing_order is not None else SagaStatus.CANCELLED
        saga.step = SagaStep.RELEASED
        saga.settlement_state = SettlementState.RELEASED
        saga.next_retry_at = None
        saga.last_error = None
        saga.updated_at = now
        emit("order.saga.released", service="order", order_id=order_uid, reservation_id=reservation_id)
        return

    raise PermanentMessageError(f"Unsupported order reply type: {envelope.type}")


class OrderService:
    async def get_buyer_orders(
        self, buyer_uid: UUID, page: int, page_size: int, session: AsyncSession
    ) -> OrderPage:
        query = (
            ORDERS_WITH_ITEMS.where(Order.buyer_uid == buyer_uid)
            .order_by(Order.created_at.desc(), Order.uid.desc())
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
        row = (await session.execute(ORDERS_WITH_ITEMS.where(Order.uid == uid))).one_or_none()
        if row is not None:
            order, item = row
            require_owner_or_admin(actor, order.buyer_uid)
            return order_response(order, item)

        saga = (
            await session.execute(select(SagaOperation).where(SagaOperation.order_uid == uid))
        ).scalar_one_or_none()
        if saga is None:
            raise OrderNotFound()
        require_owner_or_admin(actor, saga.buyer_uid)
        return saga_order_view(saga)

    async def create_order(self, *args, **kwargs):
        raise UpstreamUnavailable("Order creation Saga activates in BT3-M3-T2", "order_writes_disabled")

    async def cancel_order(self, *args, **kwargs):
        raise UpstreamUnavailable("Order cancellation activates in BT3-M3-T3", "order_writes_disabled")

    async def confirm_payment(self, *args, **kwargs):
        raise UpstreamUnavailable("Payment Pivot activates in BT3-M3-T3", "order_writes_disabled")
