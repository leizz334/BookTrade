"""Order Service domain layer: persist-first Saga + sync idempotent reservation RPC + 202 recovery.

V2.1 Contract guarantees:
1. Official `orders` table preserves ALL strict monolith constraints (status IN ('PENDING_PAYMENT',
   'PAID', 'CANCELLED'), expires_at NOT NULL AND expires_at > created_at, paired with order_items).
2. Ordinary order creation persists `saga_operations(IN_FLIGHT, RESERVING)` with deterministic
   `reservation_id` and commits BEFORE invoking Inventory's synchronous RPC (ZERO DB locks held
   across network calls).
3. Explicit business rejections (403/404/409) mark `saga_operations(FAILED)` without polluting
   `orders` and raise the exact compatible HTTP error.
4. Unknown outcomes (timeout/transport/5xx) NEVER mark failed or blindly emit ReleaseReservation;
   they keep `saga_operations(IN_FLIGHT)`, return HTTP 202 (`PROCESSING`), and let `order-worker`
   probe `GET /internal/v1/reservations/{rid}` and converge safely (with cancel tombstone on abandon).
"""

from __future__ import annotations

from datetime import timedelta
from hashlib import sha256
from hmac import digest
from typing import Any
from uuid import UUID, uuid4, uuid5

from sqlalchemy import DateTime, func, literal_column, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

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
from bt_common.http_client import InternalClientError, InternalHTTPClient, TimeoutProfile
from bt_common.messaging import (
    ROUTING_COMMIT_RESERVATION,
    ROUTING_FLASH_ORDER_CREATED,
    ROUTING_FLASH_ORDER_REJECTED,
    ROUTING_FLASH_STOCK_RESERVED,
    ROUTING_RELEASE_RESERVATION,
    ROUTING_RESERVATION_COMMITTED,
    ROUTING_RESERVATION_RELEASED,
    MessageEnvelope,
    PermanentMessageError,
    enqueue_rabbitmq_event,
)
from bt_common.telemetry import BT3_ORDER_E2E_SECONDS, BT3_ORDERS_CREATED, BT3_ORDERS_SETTLED, emit
from bt_common.tracing import annotate_current_span, start_span

from .config import get_settings
from .models import (
    Order,
    OrderItem,
    OrderOutboxEvent,
    OrderPayment,
    OrderStatus,
    OrderViewStatus,
    SagaKind,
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

EXPLICIT_REJECTION_STATUSES = frozenset({403, 404, 409})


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
    """Synthesize external OrderModel view from saga_operations when official order does not exist."""
    if saga.status == SagaStatus.IN_FLIGHT:
        view_status = OrderViewStatus.PROCESSING
    elif saga.status == SagaStatus.CANCELLED:
        view_status = OrderViewStatus.CANCELLED
    elif saga.status == SagaStatus.FAILED:
        view_status = OrderViewStatus.FAILED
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


def _enqueue_release_command(
    session: AsyncSession,
    *,
    reservation_id: UUID,
    order_uid: UUID,
    buyer_uid: UUID,
    listing_uid: UUID,
    quantity: int,
    reason: str,
    flash_activity_uid: UUID | None = None,
) -> None:
    enqueue_rabbitmq_event(
        session,
        OrderOutboxEvent,
        routing_key=ROUTING_RELEASE_RESERVATION,
        event_type=ROUTING_RELEASE_RESERVATION,
        producer="order",
        aggregate_id=order_uid,
        kind="COMMAND",
        payload={
            "reservation_id": str(reservation_id),
            "order_uid": str(order_uid),
            "buyer_uid": str(buyer_uid),
            "listing_uid": str(listing_uid),
            "quantity": int(quantity),
            "flash_activity_uid": str(flash_activity_uid) if flash_activity_uid is not None else None,
            "reason": reason,
        },
    )


def _enqueue_commit_command(
    session: AsyncSession,
    *,
    reservation_id: UUID,
    order_uid: UUID,
    txn_id: str,
    listing_uid: UUID,
    quantity: int,
    flash_activity_uid: UUID | None = None,
) -> None:
    enqueue_rabbitmq_event(
        session,
        OrderOutboxEvent,
        routing_key=ROUTING_COMMIT_RESERVATION,
        event_type=ROUTING_COMMIT_RESERVATION,
        producer="order",
        aggregate_id=order_uid,
        kind="COMMAND",
        payload={
            "reservation_id": str(reservation_id),
            "order_uid": str(order_uid),
            "txn_id": txn_id,
            "listing_uid": str(listing_uid),
            "quantity": int(quantity),
            "flash_activity_uid": str(flash_activity_uid) if flash_activity_uid is not None else None,
        },
    )


async def _ensure_order_saga(
    session: AsyncSession,
    order: Order,
    item: OrderItem,
) -> SagaOperation:
    saga = (
        await session.execute(select(SagaOperation).where(SagaOperation.order_uid == order.uid).with_for_update())
    ).scalar_one_or_none()
    if saga is not None:
        return saga
    rid = reservation_id_for_order(order.uid)
    saga = SagaOperation(
        saga_id=uuid4(),
        order_uid=order.uid,
        reservation_id=rid,
        kind=SagaKind.FLASH_ORDER if order.flash_activity_uid is not None else SagaKind.ORDINARY_ORDER,
        buyer_uid=order.buyer_uid,
        idempotency_key=order.idempotency_key,
        listing_uid=item.listing_uid,
        quantity=item.quantity,
        request_hash=order.request_hash,
        status=SagaStatus.ACTIVE_ORDER,
        step=SagaStep.RESERVED,
        settlement_state=SettlementState.NONE,
        created_at=order.created_at,
        updated_at=order.update_at,
    )
    session.add(saga)
    await session.flush()
    return saga


async def finalize_reserved_saga(
    session: AsyncSession,
    saga_id: UUID,
    snapshot: dict[str, Any],
) -> tuple[OrderModel, int]:
    """Short TX 2: promote a confirmed Inventory reservation into an official Order + OrderItem."""
    saga = (
        await session.execute(select(SagaOperation).where(SagaOperation.saga_id == saga_id).with_for_update())
    ).scalar_one()

    existing = (await session.execute(ORDERS_WITH_ITEMS.where(Order.uid == saga.order_uid))).one_or_none()
    if existing is not None:
        order, item = existing
        await session.commit()
        return order_response(order, item), 200

    # If user requested cancel while reservation RPC was in flight -> do NOT create official order; compensate!
    if saga.step in (SagaStep.CANCEL_REQUESTED, SagaStep.COMPENSATING) or saga.status == SagaStatus.CANCELLED:
        now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
        if saga.settlement_state != SettlementState.RELEASED:
            saga.step = SagaStep.COMPENSATING
            saga.settlement_state = SettlementState.PENDING_RELEASE
            saga.next_retry_at = now + timedelta(seconds=get_settings().SAGA_RECOVERY_LEASE_SECONDS)
            saga.updated_at = now
            _enqueue_release_command(
                session,
                reservation_id=saga.reservation_id,
                order_uid=saga.order_uid,
                buyer_uid=saga.buyer_uid,
                listing_uid=saga.listing_uid,
                quantity=saga.quantity,
                reason="cancelled_during_reserve",
            )
        view = saga_order_view(saga)
        await session.commit()
        return view, 202 if saga.status == SagaStatus.IN_FLIGHT else 200

    created_at = func.statement_timestamp(type_=DateTime(timezone=True))
    insert_order = (
        pg_insert(Order.__table__)
        .values(
            uid=saga.order_uid,
            buyer_uid=saga.buyer_uid,
            idempotency_key=saga.idempotency_key,
            flash_activity_uid=None,
            request_hash=saga.request_hash,
            status=OrderStatus.PENDING_PAYMENT,
            created_at=created_at,
            update_at=created_at,
            expires_at=created_at + ORDER_TTL,
        )
        .on_conflict_do_nothing(index_elements=[Order.uid])
        .returning(Order.uid, Order.created_at, Order.update_at, Order.expires_at)
    )
    inserted = (await session.execute(insert_order)).one_or_none()
    if inserted is None:
        order, item = (await session.execute(ORDERS_WITH_ITEMS.where(Order.uid == saga.order_uid))).one()
        await session.commit()
        return order_response(order, item), 200

    unit_price_cents = int(snapshot["unit_price_cents"])
    quantity = int(snapshot["quantity"])
    item = OrderItem(
        order_uid=saga.order_uid,
        listing_uid=UUID(str(snapshot["listing_uid"])),
        book_uid=UUID(str(snapshot["book_uid"])),
        seller_uid=UUID(str(snapshot["seller_uid"])),
        book_title=str(snapshot["book_title"]),
        unit_price_cents=unit_price_cents,
        quantity=quantity,
        total_cents=unit_price_cents * quantity,
    )
    session.add(item)

    saga.status = SagaStatus.ACTIVE_ORDER
    saga.step = SagaStep.RESERVED
    saga.settlement_state = SettlementState.NONE
    saga.failure_code = None
    saga.last_error = None
    saga.next_retry_at = None
    saga.updated_at = inserted.created_at

    order = Order(
        uid=inserted.uid,
        buyer_uid=saga.buyer_uid,
        idempotency_key=saga.idempotency_key,
        flash_activity_uid=None,
        request_hash=saga.request_hash,
        status=OrderStatus.PENDING_PAYMENT,
        created_at=inserted.created_at,
        update_at=inserted.update_at,
        expires_at=inserted.expires_at,
    )
    result = order_response(order, item)
    e2e = max(0.0, (inserted.created_at - saga.created_at).total_seconds()) if saga.created_at else 0.0
    await session.commit()
    BT3_ORDERS_CREATED.labels("ordinary", "created").inc()
    BT3_ORDER_E2E_SECONDS.labels("ordinary", "order_created").observe(e2e)
    annotate_current_span(
        **{
            "bt3.order_uid": str(order.uid),
            "bt3.reservation_id": str(saga.reservation_id),
            "bt3.saga_id": str(saga.saga_id),
            "bt3.lane": "ordinary",
        }
    )
    emit("order.committed", service="order", order_id=order.uid, reservation_id=saga.reservation_id, lane="ordinary")
    return result, 201


async def _mark_saga_failed(session: AsyncSession, saga_id: UUID, failure_code: str) -> None:
    saga = (
        await session.execute(select(SagaOperation).where(SagaOperation.saga_id == saga_id).with_for_update())
    ).scalar_one()
    if saga.status != SagaStatus.IN_FLIGHT:
        await session.commit()
        return
    now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
    saga.status = SagaStatus.FAILED
    saga.step = SagaStep.FAILED
    saga.settlement_state = SettlementState.NONE
    saga.failure_code = failure_code[:48]
    saga.next_retry_at = None
    saga.last_error = failure_code[:64]
    saga.updated_at = now
    await session.commit()
    BT3_ORDERS_CREATED.labels("ordinary", "rejected").inc()
    annotate_current_span(
        **{
            "bt3.order_uid": str(saga.order_uid),
            "bt3.reservation_id": str(saga.reservation_id),
            "bt3.saga_id": str(saga.saga_id),
            "bt3.failure_code": failure_code,
        }
    )
    emit("order.saga.failed", service="order", order_id=saga.order_uid, failure_code=failure_code)


async def _mark_saga_unknown_retry(session: AsyncSession, saga_id: UUID, error_code: str) -> OrderModel:
    saga = (
        await session.execute(select(SagaOperation).where(SagaOperation.saga_id == saga_id).with_for_update())
    ).scalar_one()
    now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
    if saga.status == SagaStatus.IN_FLIGHT:
        saga.last_error = error_code[:64]
        saga.next_retry_at = now + timedelta(seconds=2)
        saga.updated_at = now
    view = saga_order_view(saga)
    await session.commit()
    emit("order.saga.unknown_accepted", service="order", order_id=saga.order_uid, error=error_code)
    return view


async def recover_next_inflight_saga(
    sessions: async_sessionmaker[AsyncSession],
    inventory_client: InternalHTTPClient,
) -> bool:
    """Recover at most one due IN_FLIGHT saga without holding DB locks across network RPCs."""
    s = get_settings()
    async with sessions.begin() as session:
        due = (
            select(SagaOperation)
            .where(
                SagaOperation.status == SagaStatus.IN_FLIGHT,
                (SagaOperation.next_retry_at.is_(None)) | (SagaOperation.next_retry_at <= func.statement_timestamp()),
            )
            .order_by(SagaOperation.next_retry_at.asc().nulls_first(), SagaOperation.saga_id.asc())
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        saga = (await session.execute(due)).scalar_one_or_none()
        if saga is None:
            return False

        now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
        saga.attempts += 1
        saga.updated_at = now
        if saga.attempts > s.SAGA_RECOVERY_MAX_ATTEMPTS:
            saga.status = SagaStatus.BLOCKED
            saga.settlement_state = SettlementState.BLOCKED
            saga.next_retry_at = None
            saga.last_error = "recovery_budget_exhausted"
            emit(
                "order.saga.blocked",
                service="order",
                order_id=saga.order_uid,
                reservation_id=saga.reservation_id,
                attempts=saga.attempts,
            )
            return True

        saga.next_retry_at = now + timedelta(seconds=s.SAGA_RECOVERY_LEASE_SECONDS)
        claimed_id = saga.saga_id
        claimed_order_uid = saga.order_uid
        claimed_res_id = saga.reservation_id
        claimed_buyer_uid = saga.buyer_uid
        claimed_listing_uid = saga.listing_uid
        claimed_qty = int(saga.quantity)
        claimed_step = saga.step
        claimed_attempts = int(saga.attempts)

    # Network interaction happens strictly OUTSIDE any DB transaction.
    if claimed_step in (SagaStep.CANCEL_REQUESTED, SagaStep.COMPENSATING):
        async with sessions.begin() as session:
            saga = (
                await session.execute(select(SagaOperation).where(SagaOperation.saga_id == claimed_id).with_for_update())
            ).scalar_one()
            if saga.status == SagaStatus.IN_FLIGHT and saga.settlement_state != SettlementState.RELEASED:
                now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
                saga.step = SagaStep.COMPENSATING
                saga.settlement_state = SettlementState.PENDING_RELEASE
                delay = min(30, 2 * (2 ** max(0, claimed_attempts - 1)))
                saga.next_retry_at = now + timedelta(seconds=delay)
                saga.updated_at = now
                _enqueue_release_command(
                    session,
                    reservation_id=saga.reservation_id,
                    order_uid=saga.order_uid,
                    buyer_uid=saga.buyer_uid,
                    listing_uid=saga.listing_uid,
                    quantity=saga.quantity,
                    reason="saga_compensation_retry",
                )
        return True

    # Step is RESERVING: probe authoritative reservation state via safe GET first!
    with start_span(
        "order.saga.recover",
        service="order",
        detached_parent=True,
        attributes={
            "bt3.order_uid": str(claimed_order_uid),
            "bt3.reservation_id": str(claimed_res_id),
            "bt3.saga_id": str(claimed_id),
            "bt3.saga.attempts": claimed_attempts,
        },
    ):
        try:
            probe = await inventory_client.get(
                f"/internal/v1/reservations/{claimed_res_id}",
                timeout=TimeoutProfile(connect=0.3, read=1.0, write=0.5, pool=0.5),
                retries=1,
            )
        except InternalClientError as err:
            async with sessions.begin() as session:
                saga = (
                    await session.execute(
                        select(SagaOperation).where(SagaOperation.saga_id == claimed_id).with_for_update()
                    )
                ).scalar_one()
                if saga.status == SagaStatus.IN_FLIGHT:
                    now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
                    delay = min(30, 2 * (2 ** max(0, claimed_attempts - 1)))
                    saga.last_error = type(err).__name__[:64]
                    saga.next_retry_at = now + timedelta(seconds=delay)
                    saga.updated_at = now
            return True

    if probe.status_code == 200:
        snap = probe.json()
        res_status = snap.get("status")
        if res_status == "RESERVED":
            async with sessions() as session:
                await finalize_reserved_saga(session, claimed_id, snap)
            return True
        if res_status == "REJECTED":
            async with sessions() as session:
                await _mark_saga_failed(session, claimed_id, snap.get("failure_code") or "INSUFFICIENT_STOCK")
            return True
        if res_status == "RELEASED":
            async with sessions.begin() as session:
                saga = (
                    await session.execute(
                        select(SagaOperation).where(SagaOperation.saga_id == claimed_id).with_for_update()
                    )
                ).scalar_one()
                if saga.status == SagaStatus.IN_FLIGHT:
                    now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
                    saga.status = SagaStatus.CANCELLED
                    saga.step = SagaStep.RELEASED
                    saga.settlement_state = SettlementState.RELEASED
                    saga.next_retry_at = None
                    saga.updated_at = now
            return True
        # Unexpected COMMITTED without order -> flag BLOCKED for audit
        async with sessions.begin() as session:
            saga = (
                await session.execute(select(SagaOperation).where(SagaOperation.saga_id == claimed_id).with_for_update())
            ).scalar_one()
            saga.status = SagaStatus.BLOCKED
            saga.settlement_state = SettlementState.BLOCKED
            saga.next_retry_at = None
            saga.last_error = f"unexpected_res_status_{res_status}"[:64]
        return True

    if probe.status_code == 404:
        # Reservation never landed yet: retry with exact same deterministic reservation_id within bounded window,
        # otherwise emit cancel tombstone (ReleaseReservation) so delayed packets cannot lock stock!
        if claimed_attempts <= s.SAGA_RETRY_RESERVE_MAX_ATTEMPTS:
            try:
                resp = await inventory_client.post(
                    "/internal/v1/reservations",
                    json_body={
                        "reservation_id": str(claimed_res_id),
                        "order_uid": str(claimed_order_uid),
                        "buyer_uid": str(claimed_buyer_uid),
                        "listing_uid": str(claimed_listing_uid),
                        "quantity": claimed_qty,
                    },
                    timeout=TimeoutProfile(
                        connect=s.RESERVATION_RPC_CONNECT_TIMEOUT,
                        read=s.RESERVATION_RPC_READ_TIMEOUT,
                        write=0.5,
                        pool=0.5,
                    ),
                )
            except InternalClientError as err:
                async with sessions.begin() as session:
                    saga = (
                        await session.execute(
                            select(SagaOperation).where(SagaOperation.saga_id == claimed_id).with_for_update()
                        )
                    ).scalar_one()
                    if saga.status == SagaStatus.IN_FLIGHT:
                        now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
                        saga.last_error = type(err).__name__[:64]
                        saga.next_retry_at = now + timedelta(seconds=2 * claimed_attempts)
                        saga.updated_at = now
                return True

            if resp.status_code == 200:
                async with sessions() as session:
                    await finalize_reserved_saga(session, claimed_id, resp.json())
                return True
            if resp.status_code in EXPLICIT_REJECTION_STATUSES:
                code = resp.json().get("error_code") or "INSUFFICIENT_STOCK"
                async with sessions() as session:
                    await _mark_saga_failed(session, claimed_id, code)
                return True

        # Abandon safely via cancel tombstone (ReleaseReservation Outbox) — NEVER assume free without tombstone!
        async with sessions.begin() as session:
            saga = (
                await session.execute(select(SagaOperation).where(SagaOperation.saga_id == claimed_id).with_for_update())
            ).scalar_one()
            if saga.status == SagaStatus.IN_FLIGHT:
                now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
                saga.step = SagaStep.COMPENSATING
                saga.settlement_state = SettlementState.PENDING_RELEASE
                saga.next_retry_at = now + timedelta(seconds=s.SAGA_RECOVERY_LEASE_SECONDS)
                saga.last_error = "abandoned_tombstone_sent"
                saga.updated_at = now
                _enqueue_release_command(
                    session,
                    reservation_id=saga.reservation_id,
                    order_uid=saga.order_uid,
                    buyer_uid=saga.buyer_uid,
                    listing_uid=saga.listing_uid,
                    quantity=saga.quantity,
                    reason="saga_timeout_abandon",
                )
        return True

    # 5xx on GET probe -> backoff
    async with sessions.begin() as session:
        saga = (
            await session.execute(select(SagaOperation).where(SagaOperation.saga_id == claimed_id).with_for_update())
        ).scalar_one()
        if saga.status == SagaStatus.IN_FLIGHT:
            now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
            delay = min(30, 2 * (2 ** max(0, claimed_attempts - 1)))
            saga.last_error = f"probe_http_{probe.status_code}"
            saga.next_retry_at = now + timedelta(seconds=delay)
            saga.updated_at = now
    return True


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
        if saga is None or saga.settlement_state == SettlementState.COMMITTED:
            return
        now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
        saga.status = SagaStatus.COMPLETED
        saga.step = SagaStep.COMMITTED
        saga.settlement_state = SettlementState.COMMITTED
        saga.next_retry_at = None
        saga.last_error = None
        saga.updated_at = now
        lane = "flash" if saga.kind == SagaKind.FLASH_ORDER else "ordinary"
        if saga.created_at is not None:
            BT3_ORDER_E2E_SECONDS.labels(lane, "reservation_committed").observe(
                max(0.0, (now - saga.created_at).total_seconds())
            )
        annotate_current_span(
            **{
                "bt3.order_uid": str(order_uid),
                "bt3.reservation_id": str(reservation_id),
                "bt3.saga_id": str(saga.saga_id),
                "bt3.lane": lane,
            }
        )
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
        if saga is None or saga.settlement_state == SettlementState.RELEASED:
            return
        now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
        existing_order = await session.get(Order, order_uid)
        saga.status = SagaStatus.COMPLETED if existing_order is not None else SagaStatus.CANCELLED
        saga.step = SagaStep.RELEASED
        saga.settlement_state = SettlementState.RELEASED
        saga.next_retry_at = None
        saga.last_error = None
        saga.updated_at = now
        lane = "flash" if saga.kind == SagaKind.FLASH_ORDER else "ordinary"
        if saga.created_at is not None:
            BT3_ORDER_E2E_SECONDS.labels(lane, "reservation_released").observe(
                max(0.0, (now - saga.created_at).total_seconds())
            )
        annotate_current_span(
            **{
                "bt3.order_uid": str(order_uid),
                "bt3.reservation_id": str(reservation_id),
                "bt3.saga_id": str(saga.saga_id),
                "bt3.lane": lane,
            }
        )
        emit("order.saga.released", service="order", order_id=order_uid, reservation_id=reservation_id)
        return

    raise PermanentMessageError(f"Unsupported order reply type: {envelope.type}")


async def handle_flash_stock_reserved(session: AsyncSession, envelope: MessageEnvelope) -> None:
    """Transactional Inbox handler for bt3.order.flash_orders (flash.stock_reserved.v1).

    In a SINGLE order_db transaction alongside inbox_messages:
    - Enforces strict 1-per-buyer uniqueness on (flash_activity_uid, buyer_uid).
    - Creates official Order(PENDING_PAYMENT, expires_at=now+15m) + OrderItem + SagaOperation(FLASH_ORDER)
      + flash.order_created.v1 Outbox reply, OR emits flash.order_rejected.v1 on deterministic conflict.
    - Commits BEFORE RabbitMQ basic.ack.
    """
    if envelope.type != ROUTING_FLASH_STOCK_RESERVED:
        raise PermanentMessageError(f"Unsupported flash order event type: {envelope.type}")
    payload = envelope.payload
    try:
        request_uid = UUID(str(payload["request_uid"]))
        order_uid = UUID(str(payload["order_uid"]))
        reservation_id = UUID(str(payload["reservation_id"]))
        activity_uid = UUID(str(payload["activity_uid"]))
        generation = int(payload["generation"])
        buyer_uid = UUID(str(payload["buyer_uid"]))
        listing_uid = UUID(str(payload["listing_uid"]))
        book_uid = UUID(str(payload["book_uid"]))
        seller_uid = UUID(str(payload["seller_uid"]))
        book_title = str(payload["book_title"])
        unit_price_cents = int(payload["unit_price_cents"])
        quantity = int(payload.get("quantity", 1))
        request_hash = str(payload["request_hash"])
        if quantity != 1 or unit_price_cents <= 0 or len(request_hash) != 64:
            raise ValueError("Invalid quantity, price, or request_hash")
    except (KeyError, ValueError, TypeError) as err:
        raise PermanentMessageError(f"Invalid flash.stock_reserved payload: {err}") from err

    # Serialize concurrent deliveries for the same (activity_uid, buyer_uid) without table-wide locking.
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:lock_key, 0))"),
        {"lock_key": f"order-flash-buyer:{activity_uid}:{buyer_uid}"},
    )

    def _emit_created() -> None:
        enqueue_rabbitmq_event(
            session,
            OrderOutboxEvent,
            routing_key=ROUTING_FLASH_ORDER_CREATED,
            event_type=ROUTING_FLASH_ORDER_CREATED,
            producer="order",
            aggregate_id=order_uid,
            kind="REPLY",
            correlation_id=envelope.correlation_id,
            causation_id=envelope.message_id,
            payload={
                "request_uid": str(request_uid),
                "order_uid": str(order_uid),
                "reservation_id": str(reservation_id),
                "activity_uid": str(activity_uid),
                "generation": generation,
                "buyer_uid": str(buyer_uid),
            },
        )

    def _emit_rejected(reason: str) -> None:
        enqueue_rabbitmq_event(
            session,
            OrderOutboxEvent,
            routing_key=ROUTING_FLASH_ORDER_REJECTED,
            event_type=ROUTING_FLASH_ORDER_REJECTED,
            producer="order",
            aggregate_id=order_uid,
            kind="REPLY",
            correlation_id=envelope.correlation_id,
            causation_id=envelope.message_id,
            payload={
                "request_uid": str(request_uid),
                "order_uid": str(order_uid),
                "reservation_id": str(reservation_id),
                "activity_uid": str(activity_uid),
                "generation": generation,
                "buyer_uid": str(buyer_uid),
                "reason": reason,
            },
        )

    existing_same = await session.get(Order, order_uid)
    if existing_same is not None:
        if existing_same.flash_activity_uid != activity_uid or existing_same.buyer_uid != buyer_uid:
            raise PermanentMessageError(f"Flash order_uid {order_uid} ownership mismatch")
        _emit_created()
        return

    prior_buyer_order = (
        await session.execute(
            select(Order.uid).where(
                Order.flash_activity_uid == activity_uid,
                Order.buyer_uid == buyer_uid,
            )
        )
    ).scalar_one_or_none()
    if prior_buyer_order is not None:
        _emit_rejected("buyer_limit")
        BT3_ORDERS_CREATED.labels("flash", "rejected").inc()
        emit(
            "order.flash_rejected",
            service="order",
            order_id=order_uid,
            flash_request_id=request_uid,
            activity_id=activity_uid,
            reason="buyer_limit",
        )
        return

    if seller_uid == buyer_uid:
        _emit_rejected("self_purchase")
        BT3_ORDERS_CREATED.labels("flash", "rejected").inc()
        emit(
            "order.flash_rejected",
            service="order",
            order_id=order_uid,
            flash_request_id=request_uid,
            activity_id=activity_uid,
            reason="self_purchase",
        )
        return

    now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
    order = Order(
        uid=order_uid,
        buyer_uid=buyer_uid,
        idempotency_key=None,
        flash_activity_uid=activity_uid,
        request_hash=request_hash,
        status=OrderStatus.PENDING_PAYMENT,
        created_at=now,
        update_at=now,
        expires_at=now + ORDER_TTL,
    )
    item = OrderItem(
        order_uid=order_uid,
        listing_uid=listing_uid,
        book_uid=book_uid,
        seller_uid=seller_uid,
        book_title=book_title,
        unit_price_cents=unit_price_cents,
        quantity=quantity,
        total_cents=unit_price_cents * quantity,
    )
    saga = SagaOperation(
        saga_id=uuid4(),
        order_uid=order_uid,
        reservation_id=reservation_id,
        kind=SagaKind.FLASH_ORDER,
        buyer_uid=buyer_uid,
        idempotency_key=None,
        listing_uid=listing_uid,
        quantity=quantity,
        request_hash=request_hash,
        status=SagaStatus.ACTIVE_ORDER,
        step=SagaStep.RESERVED,
        settlement_state=SettlementState.NONE,
        attempts=0,
        next_retry_at=None,
        last_error=None,
        created_at=now,
        updated_at=now,
    )
    session.add_all([order, item, saga])
    _emit_created()
    await session.flush()
    BT3_ORDERS_CREATED.labels("flash", "created").inc()
    if envelope.occurred_at is not None:
        BT3_ORDER_E2E_SECONDS.labels("flash", "order_created").observe(
            max(0.0, (now - envelope.occurred_at).total_seconds())
        )
    annotate_current_span(
        **{
            "bt3.order_uid": str(order_uid),
            "bt3.reservation_id": str(reservation_id),
            "bt3.saga_id": str(saga.saga_id),
            "bt3.flash_request_id": str(request_uid),
            "bt3.lane": "flash",
        }
    )
    emit(
        "order.flash_created",
        service="order",
        order_id=order_uid,
        flash_request_id=request_uid,
        activity_id=activity_uid,
        reservation_id=reservation_id,
    )


class OrderService:
    async def create_order(
        self,
        data: OrderCreateModel,
        key: str,
        session: AsyncSession,
        *,
        actor: AuthenticatedActor,
        inventory_client: InternalHTTPClient,
    ) -> tuple[OrderModel, int]:
        """Persist-first Saga + sync idempotent reservation RPC (zero DB lock held across RPC)."""
        fingerprint = request_fingerprint(data)

        # Short TX 1: check historical/finalized orders or atomically claim independent saga_operations row.
        existing_order = (
            await session.execute(
                ORDERS_WITH_ITEMS.where(Order.buyer_uid == actor.uid, Order.idempotency_key == key)
            )
        ).one_or_none()
        if existing_order is not None:
            order, item = existing_order
            if order.request_hash != fingerprint:
                raise IdempotencyConflict()
            emit("order.replay", service="order", order_id=order.uid, lane="ordinary")
            return order_response(order, item), 200

        order_uid = uuid4()
        saga_id = uuid4()
        res_id = reservation_id_for_order(order_uid)
        now_expr = func.clock_timestamp()

        claim = (
            pg_insert(SagaOperation.__table__)
            .values(
                saga_id=saga_id,
                order_uid=order_uid,
                reservation_id=res_id,
                kind=SagaKind.ORDINARY_ORDER,
                buyer_uid=actor.uid,
                idempotency_key=key,
                listing_uid=data.listing_uid,
                quantity=data.quantity,
                request_hash=fingerprint,
                status=SagaStatus.IN_FLIGHT,
                step=SagaStep.RESERVING,
                settlement_state=SettlementState.NONE,
                attempts=0,
                next_retry_at=now_expr + timedelta(seconds=5),
                created_at=now_expr,
                updated_at=now_expr,
            )
            .on_conflict_do_nothing(
                index_elements=[SagaOperation.buyer_uid, SagaOperation.idempotency_key],
                index_where=SagaOperation.idempotency_key.is_not(None),
            )
            .returning(SagaOperation.saga_id)
        )
        claimed_id = (await session.execute(claim)).scalar_one_or_none()
        if claimed_id is None:
            existing_saga = (
                await session.execute(
                    select(SagaOperation).where(
                        SagaOperation.buyer_uid == actor.uid,
                        SagaOperation.idempotency_key == key,
                    )
                )
            ).scalar_one()
            saga_req_hash = existing_saga.request_hash
            saga_order_uid = existing_saga.order_uid
            saga_status = existing_saga.status
            saga_failure_code = existing_saga.failure_code
            saga_view = saga_order_view(existing_saga)
            if saga_req_hash != fingerprint:
                await session.rollback()
                raise IdempotencyConflict()
            existing_ord = (
                await session.execute(ORDERS_WITH_ITEMS.where(Order.uid == saga_order_uid))
            ).one_or_none()
            ord_model = order_response(existing_ord[0], existing_ord[1]) if existing_ord is not None else None
            await session.rollback()
            if ord_model is not None:
                emit("order.replay", service="order", order_id=ord_model.uid, lane="ordinary")
                return ord_model, 200
            if saga_status == SagaStatus.FAILED:
                raise_for_reservation_failure(saga_failure_code)
            if saga_status == SagaStatus.CANCELLED:
                return saga_view, 200
            return saga_view, 202

        # Commit TX 1 immediately BEFORE network call so ZERO DB row locks are held during RPC!
        await session.commit()
        annotate_current_span(
            **{
                "bt3.order_uid": str(order_uid),
                "bt3.reservation_id": str(res_id),
                "bt3.saga_id": str(saga_id),
                "bt3.lane": "ordinary",
            }
        )

        # Step 2: Synchronous idempotent reservation RPC (no blind auto-retry on POST).
        s = get_settings()
        try:
            resp = await inventory_client.post(
                "/internal/v1/reservations",
                json_body={
                    "reservation_id": str(res_id),
                    "order_uid": str(order_uid),
                    "buyer_uid": str(actor.uid),
                    "listing_uid": str(data.listing_uid),
                    "quantity": int(data.quantity),
                },
                timeout=TimeoutProfile(
                    connect=s.RESERVATION_RPC_CONNECT_TIMEOUT,
                    read=s.RESERVATION_RPC_READ_TIMEOUT,
                    write=0.5,
                    pool=0.5,
                ),
            )
        except InternalClientError as err:
            view = await _mark_saga_unknown_retry(session, saga_id, type(err).__name__)
            return view, 202

        # Step 3a: Confirmed reservation -> promote into official orders + order_items (201 Created).
        if resp.status_code == 200:
            return await finalize_reserved_saga(session, saga_id, resp.json())

        # Step 3a (explicit business rejection): mark saga FAILED without polluting orders table.
        if resp.status_code in EXPLICIT_REJECTION_STATUSES:
            try:
                failure_code = resp.json().get("error_code") or "INSUFFICIENT_STOCK"
            except Exception:
                failure_code = "INSUFFICIENT_STOCK"
            await _mark_saga_failed(session, saga_id, failure_code)
            raise_for_reservation_failure(failure_code)

        # Step 3b: 5xx / unexpected status -> unknown outcome, keep IN_FLIGHT and return 202 Accepted.
        view = await _mark_saga_unknown_retry(session, saga_id, f"inventory_http_{resp.status_code}")
        return view, 202

    async def get_buyer_orders(
        self, buyer_uid: UUID, page: int, page_size: int, session: AsyncSession
    ) -> OrderPage:
        # Include active IN_FLIGHT PROCESSING sagas alongside official orders so buyers never lose a 202 order.
        inflight_sagas = (
            await session.execute(
                select(SagaOperation)
                .where(SagaOperation.buyer_uid == buyer_uid, SagaOperation.status == SagaStatus.IN_FLIGHT)
                .order_by(SagaOperation.created_at.desc(), SagaOperation.order_uid.desc())
                .limit(20)
            )
        ).scalars().all()
        if not inflight_sagas:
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

        offset = (page - 1) * page_size
        fetch_limit = offset + page_size + 1
        rows = (
            await session.execute(
                ORDERS_WITH_ITEMS.where(Order.buyer_uid == buyer_uid)
                .order_by(Order.created_at.desc(), Order.uid.desc())
                .limit(fetch_limit)
            )
        ).all()
        official_uids = {order.uid for order, _ in rows}
        combined: list[OrderModel] = [order_response(order, item) for order, item in rows]
        for saga in inflight_sagas:
            if saga.order_uid not in official_uids:
                combined.append(saga_order_view(saga))
        combined.sort(key=lambda m: (m.created_at, m.uid), reverse=True)
        sliced = combined[offset : offset + page_size + 1]
        return OrderPage(
            items=sliced[:page_size],
            page=page,
            page_size=page_size,
            has_next=page < MAX_ORDER_PAGE and len(sliced) > page_size,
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

    async def _cancel_locked_order(
        self,
        order: Order,
        item: OrderItem,
        session: AsyncSession,
        *,
        reason: str,
    ) -> None:
        now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
        order.status = OrderStatus.CANCELLED
        order.update_at = now
        saga = await _ensure_order_saga(session, order, item)
        saga.status = SagaStatus.ACTIVE_ORDER
        saga.step = SagaStep.RELEASING
        saga.settlement_state = SettlementState.PENDING_RELEASE
        saga.next_retry_at = None
        saga.updated_at = now
        _enqueue_release_command(
            session,
            reservation_id=saga.reservation_id,
            order_uid=order.uid,
            buyer_uid=order.buyer_uid,
            listing_uid=item.listing_uid,
            quantity=item.quantity,
            flash_activity_uid=order.flash_activity_uid,
            reason=reason,
        )
        await session.flush()

    async def cancel_order(self, uid: UUID, session: AsyncSession, *, actor: AuthenticatedActor) -> OrderModel:
        """Buyer cancellation mutually exclusive with payment & expiry on order_db row lock."""
        row = (
            await session.execute(LOCKED_ORDERS.where(Order.uid == uid, Order.buyer_uid == actor.uid))
        ).one_or_none()
        if row is not None:
            order, item = row
            if order.status == OrderStatus.CANCELLED:
                result = order_response(order, item)
                await session.commit()
                return result
            if order.status != OrderStatus.PENDING_PAYMENT:
                await session.rollback()
                raise OrderStateConflict()
            await self._cancel_locked_order(order, item, session, reason="buyer_cancelled")
            result = order_response(order, item)
            await session.commit()
            lane = "flash" if order.flash_activity_uid is not None else "ordinary"
            BT3_ORDERS_SETTLED.labels(lane, "cancelled").inc()
            annotate_current_span(
                **{
                    "bt3.order_uid": str(order.uid),
                    "bt3.reservation_id": str(reservation_id_for_order(order.uid)),
                    "bt3.lane": lane,
                }
            )
            emit("order.cancelled", service="order", order_id=order.uid, reason="buyer_cancelled")
            return result

        # Check whether an official order exists for another buyer (403) before falling back to saga_operations.
        existing_ord = (await session.execute(select(Order.uid).where(Order.uid == uid))).scalar_one_or_none()
        if existing_ord is not None:
            await session.rollback()
            raise InsufficientPermission()

        saga = (
            await session.execute(select(SagaOperation).where(SagaOperation.order_uid == uid).with_for_update())
        ).scalar_one_or_none()
        if saga is None:
            await session.rollback()
            raise OrderNotFound()
        if saga.buyer_uid != actor.uid:
            await session.rollback()
            raise InsufficientPermission()
        if saga.status == SagaStatus.CANCELLED:
            view = saga_order_view(saga)
            await session.commit()
            return view
        if saga.status == SagaStatus.FAILED:
            await session.rollback()
            raise OrderStateConflict()

        # In-flight PROCESSING order cancel: record cancel intent & emit ReleaseReservation tombstone!
        now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
        if saga.step != SagaStep.CANCEL_REQUESTED:
            saga.step = SagaStep.CANCEL_REQUESTED
            saga.settlement_state = SettlementState.PENDING_RELEASE
            saga.next_retry_at = now + timedelta(seconds=5)
            saga.updated_at = now
            _enqueue_release_command(
                session,
                reservation_id=saga.reservation_id,
                order_uid=saga.order_uid,
                buyer_uid=saga.buyer_uid,
                listing_uid=saga.listing_uid,
                quantity=saga.quantity,
                reason="buyer_cancelled_inflight",
            )
        view = saga_order_view(saga)
        await session.commit()
        emit("order.inflight_cancel_requested", service="order", order_id=uid, reservation_id=saga.reservation_id)
        return view

    async def cancel_next_expired(self, session: AsyncSession) -> float | None:
        """Order-owned automatic expiry adjudication (SKIP LOCKED, emits ReleaseReservation Outbox)."""
        query = (
            LOCKED_ORDERS.where(
                Order.status == literal_column("'PENDING_PAYMENT'"),
                Order.expires_at <= func.statement_timestamp(),
            )
            .order_by(Order.expires_at, Order.uid)
            .limit(1)
            .with_for_update(of=Order, skip_locked=True)
        )
        row = (await session.execute(query)).one_or_none()
        if row is None:
            return None
        order, item = row
        await self._cancel_locked_order(order, item, session, reason="order_expired")
        delay = (order.update_at - order.expires_at).total_seconds()
        await session.commit()
        lane = "flash" if order.flash_activity_uid is not None else "ordinary"
        BT3_ORDERS_SETTLED.labels(lane, "expired").inc()
        emit("order.expired", service="order", order_id=order.uid, delay_seconds=round(delay, 3))
        return delay

    async def confirm_payment(self, data: SimulatedPaymentModel, session: AsyncSession) -> PaymentReceipt:
        """Payment Pivot Transaction (NO PAYMENT_PROCESSING): PAID + OrderPayment + CommitReservation Outbox."""
        row = (await session.execute(LOCKED_ORDERS.where(Order.uid == data.order_uid))).one_or_none()
        if row is None:
            saga = (
                await session.execute(select(SagaOperation.status).where(SagaOperation.order_uid == data.order_uid))
            ).scalar_one_or_none()
            await session.rollback()
            if saga is not None:
                raise OrderStateConflict()
            raise OrderNotFound()
        order, item = row

        prior = await session.get(OrderPayment, data.txn_id)
        if prior is not None:
            receipt = payment_receipt(prior, data)
            await session.commit()
            return receipt

        if order.status != OrderStatus.PENDING_PAYMENT:
            await session.rollback()
            raise OrderStateConflict()

        now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
        if now >= order.expires_at:
            await session.rollback()
            raise OrderExpired()
        if data.amount_cents != item.total_cents:
            await session.rollback()
            raise PaymentAmountMismatch()

        claim = (
            pg_insert(OrderPayment.__table__)
            .values(
                txn_id=data.txn_id,
                order_uid=data.order_uid,
                amount_cents=data.amount_cents,
                paid_at=now,
            )
            .on_conflict_do_nothing(index_elements=[OrderPayment.txn_id])
            .returning(OrderPayment.txn_id)
        )
        if (await session.execute(claim)).scalar_one_or_none() is None:
            existing_pay = await session.get_one(OrderPayment, data.txn_id)
            receipt = payment_receipt(existing_pay, data)
            await session.commit()
            return receipt

        order.status = OrderStatus.PAID
        order.update_at = now
        saga = await _ensure_order_saga(session, order, item)
        saga.status = SagaStatus.ACTIVE_ORDER
        saga.step = SagaStep.COMMITTING
        saga.settlement_state = SettlementState.PENDING_COMMIT
        saga.next_retry_at = None
        saga.updated_at = now
        _enqueue_commit_command(
            session,
            reservation_id=saga.reservation_id,
            order_uid=order.uid,
            txn_id=data.txn_id,
            listing_uid=item.listing_uid,
            quantity=item.quantity,
            flash_activity_uid=order.flash_activity_uid,
        )
        await session.flush()
        payment = await session.get_one(OrderPayment, data.txn_id)
        receipt = payment_receipt(payment, data)
        await session.commit()
        lane = "flash" if order.flash_activity_uid is not None else "ordinary"
        BT3_ORDERS_SETTLED.labels(lane, "paid").inc()
        annotate_current_span(
            **{
                "bt3.order_uid": str(order.uid),
                "bt3.reservation_id": str(saga.reservation_id),
                "bt3.saga_id": str(saga.saga_id),
                "bt3.lane": lane,
            }
        )
        emit(
            "order.payment.pivot_committed",
            service="order",
            order_id=order.uid,
            reservation_id=saga.reservation_id,
            txn_id=data.txn_id,
        )
        return receipt
