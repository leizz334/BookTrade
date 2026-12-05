"""Isolated ORM models for order_db (independent OrderBase MetaData, strict orders constraints preserved).

V2.1 Contract Addendum:
- `orders` keeps ALL original strict constraints (status IN ('PENDING_PAYMENT','PAID','CANCELLED'),
  expires_at NOT NULL AND expires_at > created_at, official order always paired with order_items).
- Pending / unknown ordinary order creations and post-order inventory settlement states live in
  the independent `saga_operations` table; official `orders` rows are created ONLY after Inventory
  confirms stock reservation.
"""

from datetime import datetime
from enum import StrEnum
import uuid

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    UniqueConstraint,
    func,
    text,
)
import sqlalchemy.dialects.postgresql as pg
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class OrderBase(DeclarativeBase):
    pass


class OrderStatus(StrEnum):
    PENDING_PAYMENT = "PENDING_PAYMENT"
    PAID = "PAID"
    CANCELLED = "CANCELLED"


class OrderViewStatus(StrEnum):
    PROCESSING = "PROCESSING"
    PENDING_PAYMENT = "PENDING_PAYMENT"
    PAID = "PAID"
    CANCELLED = "CANCELLED"
    FAILED = "FAILED"


class SagaKind(StrEnum):
    ORDINARY_ORDER = "ORDINARY_ORDER"
    FLASH_ORDER = "FLASH_ORDER"


class SagaStatus(StrEnum):
    IN_FLIGHT = "IN_FLIGHT"
    ACTIVE_ORDER = "ACTIVE_ORDER"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    COMPLETED = "COMPLETED"
    BLOCKED = "BLOCKED"


class SagaStep(StrEnum):
    RESERVING = "RESERVING"
    CANCEL_REQUESTED = "CANCEL_REQUESTED"
    RESERVED = "RESERVED"
    COMMITTING = "COMMITTING"
    RELEASING = "RELEASING"
    COMPENSATING = "COMPENSATING"
    COMMITTED = "COMMITTED"
    RELEASED = "RELEASED"
    FAILED = "FAILED"


class SettlementState(StrEnum):
    NONE = "NONE"
    PENDING_COMMIT = "PENDING_COMMIT"
    COMMITTED = "COMMITTED"
    PENDING_RELEASE = "PENDING_RELEASE"
    RELEASED = "RELEASED"
    BLOCKED = "BLOCKED"


class Order(OrderBase):
    """Official orders table with strictly preserved monolith/M2 field and CHECK constraints."""

    __tablename__ = "orders"
    __table_args__ = (
        UniqueConstraint("buyer_uid", "idempotency_key", name="uq_orders_buyer_idempotency_key"),
        UniqueConstraint("flash_activity_uid", "buyer_uid", name="uq_orders_flash_buyer"),
        CheckConstraint("(flash_activity_uid IS NULL) <> (idempotency_key IS NULL)", name="ck_orders_source"),
        CheckConstraint("status IN ('PENDING_PAYMENT', 'PAID', 'CANCELLED')", name="ck_orders_status"),
        CheckConstraint("expires_at > created_at", name="ck_orders_expiry"),
        Index("ix_orders_buyer_created_uid", "buyer_uid", "created_at", "uid"),
        Index(
            "ix_orders_pending_expiry",
            "expires_at",
            "uid",
            postgresql_where=text("status = 'PENDING_PAYMENT'"),
        ),
    )

    uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    buyer_uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), nullable=False)
    idempotency_key: Mapped[str | None] = mapped_column(String(128), nullable=True)
    flash_activity_uid: Mapped[uuid.UUID | None] = mapped_column(pg.UUID(as_uuid=True), nullable=True)
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    update_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class OrderItem(OrderBase):
    __tablename__ = "order_items"
    __table_args__ = (
        CheckConstraint("quantity > 0", name="ck_order_items_quantity"),
        CheckConstraint("unit_price_cents > 0", name="ck_order_items_price"),
        CheckConstraint("total_cents = CAST(unit_price_cents AS bigint) * quantity", name="ck_order_items_total"),
        Index("ix_order_items_listing_uid", "listing_uid"),
    )

    order_uid: Mapped[uuid.UUID] = mapped_column(
        pg.UUID(as_uuid=True), ForeignKey("orders.uid", name="fk_order_items_order", ondelete="CASCADE"), primary_key=True
    )
    listing_uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), nullable=False)
    book_uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), nullable=False)
    seller_uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), nullable=False)
    book_title: Mapped[str] = mapped_column(String, nullable=False)
    unit_price_cents: Mapped[int] = mapped_column(Integer, nullable=False)
    quantity: Mapped[int] = mapped_column(Integer, nullable=False)
    total_cents: Mapped[int] = mapped_column(BigInteger, nullable=False)


class OrderPayment(OrderBase):
    __tablename__ = "order_payments"
    __table_args__ = (
        UniqueConstraint("order_uid", name="uq_order_payments_order_uid"),
        CheckConstraint("amount_cents > 0", name="ck_order_payments_amount"),
    )

    txn_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    order_uid: Mapped[uuid.UUID] = mapped_column(
        pg.UUID(as_uuid=True), ForeignKey("orders.uid", name="fk_order_payments_order", ondelete="CASCADE"), nullable=False
    )
    amount_cents: Mapped[int] = mapped_column(BigInteger, nullable=False)
    paid_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class SagaOperation(OrderBase):
    """Independent durable Saga journal carrying in-flight orders & async inventory settlement state."""

    __tablename__ = "saga_operations"
    __table_args__ = (
        UniqueConstraint("order_uid", name="uq_saga_operations_order_uid"),
        UniqueConstraint("reservation_id", name="uq_saga_operations_reservation_id"),
        CheckConstraint("kind IN ('ORDINARY_ORDER', 'FLASH_ORDER')", name="ck_saga_kind"),
        CheckConstraint("quantity > 0", name="ck_saga_quantity"),
        CheckConstraint(
            "status IN ('IN_FLIGHT', 'ACTIVE_ORDER', 'FAILED', 'CANCELLED', 'COMPLETED', 'BLOCKED')",
            name="ck_saga_status",
        ),
        CheckConstraint(
            "step IN ('RESERVING', 'CANCEL_REQUESTED', 'RESERVED', 'COMMITTING', "
            "'RELEASING', 'COMPENSATING', 'COMMITTED', 'RELEASED', 'FAILED')",
            name="ck_saga_step",
        ),
        CheckConstraint(
            "settlement_state IN ('NONE', 'PENDING_COMMIT', 'COMMITTED', 'PENDING_RELEASE', 'RELEASED', 'BLOCKED')",
            name="ck_saga_settlement_state",
        ),
        CheckConstraint("attempts >= 0", name="ck_saga_attempts"),
        Index(
            "uq_saga_buyer_idempotency_key",
            "buyer_uid",
            "idempotency_key",
            unique=True,
            postgresql_where=text("idempotency_key IS NOT NULL"),
        ),
        Index(
            "ix_saga_recovery_due",
            "next_retry_at",
            "saga_id",
            postgresql_where=text("status = 'IN_FLIGHT'"),
        ),
        Index(
            "ix_saga_settlement_pending",
            "updated_at",
            "saga_id",
            postgresql_where=text("settlement_state IN ('PENDING_COMMIT', 'PENDING_RELEASE')"),
        ),
        Index("ix_saga_buyer_created", "buyer_uid", "created_at", "order_uid"),
    )

    saga_id: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    order_uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), nullable=False)
    reservation_id: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), nullable=False)
    kind: Mapped[str] = mapped_column(
        String(24), nullable=False, default=SagaKind.ORDINARY_ORDER, server_default=text("'ORDINARY_ORDER'")
    )
    buyer_uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), nullable=False)
    idempotency_key: Mapped[str | None] = mapped_column(String(128), nullable=True)
    listing_uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), nullable=False)
    quantity: Mapped[int] = mapped_column(Integer, nullable=False)
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(24), nullable=False)
    step: Mapped[str] = mapped_column(String(32), nullable=False)
    settlement_state: Mapped[str] = mapped_column(
        String(24), nullable=False, default=SettlementState.NONE, server_default=text("'NONE'")
    )
    failure_code: Mapped[str | None] = mapped_column(String(48), nullable=True)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    next_retry_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_error: Mapped[str | None] = mapped_column(String(64), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class OrderOutboxEvent(OrderBase):
    __tablename__ = "outbox_events"
    __table_args__ = (
        CheckConstraint("channel IN ('LOCAL_CELERY', 'RABBITMQ')", name="ck_ord_outbox_channel"),
        CheckConstraint(
            "status IN ('PENDING', 'DELIVERED', 'PUBLISHED', 'COMPLETED', 'FAILED')",
            name="ck_ord_outbox_status",
        ),
        CheckConstraint("attempts >= 0", name="ck_ord_outbox_attempts"),
        CheckConstraint("(status = 'COMPLETED') = (completed_at IS NOT NULL)", name="ck_ord_outbox_receipt"),
        CheckConstraint("(status = 'PUBLISHED') = (published_at IS NOT NULL)", name="ck_ord_outbox_published"),
        CheckConstraint(
            "status NOT IN ('FAILED', 'COMPLETED', 'PUBLISHED') OR claim_token IS NULL",
            name="ck_ord_outbox_claim",
        ),
        Index(
            "ix_ord_outbox_due",
            "available_at",
            "event_id",
            postgresql_where=text("status IN ('PENDING', 'DELIVERED')"),
        ),
    )

    event_id: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    trace_id: Mapped[uuid.UUID | None] = mapped_column(pg.UUID(as_uuid=True), nullable=True)
    channel: Mapped[str] = mapped_column(
        String(16), nullable=False, default="RABBITMQ", server_default=text("'RABBITMQ'")
    )
    routing_key: Mapped[str | None] = mapped_column(String(120), nullable=True)
    event_type: Mapped[str] = mapped_column(String(100), nullable=False)
    payload: Mapped[dict] = mapped_column(pg.JSONB, nullable=False)
    status: Mapped[str] = mapped_column(String(15), nullable=False, default="PENDING", server_default=text("'PENDING'"))
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    claim_token: Mapped[uuid.UUID | None] = mapped_column(pg.UUID(as_uuid=True), nullable=True)
    available_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_error: Mapped[str | None] = mapped_column(String(32), nullable=True)


class OrderInboxMessage(OrderBase):
    __tablename__ = "inbox_messages"

    consumer: Mapped[str] = mapped_column(String(64), primary_key=True)
    message_id: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), primary_key=True)
    message_type: Mapped[str] = mapped_column(String(100), nullable=False)
    payload_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    processed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
