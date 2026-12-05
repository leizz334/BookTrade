"""Isolated ORM models for trade_db (independent SQLAlchemy MetaData, zero cross-DB FKs)."""

from datetime import date, datetime
from enum import StrEnum
import uuid

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Date,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
import sqlalchemy.dialects.postgresql as pg
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class TradeBase(DeclarativeBase):
    pass


class ListingStatus(StrEnum):
    ACTIVE = "ACTIVE"
    INACTIVE = "INACTIVE"


class OrderStatus(StrEnum):
    PENDING_PAYMENT = "PENDING_PAYMENT"
    PAID = "PAID"
    CANCELLED = "CANCELLED"


class FlashActivityStatus(StrEnum):
    DRAFT = "DRAFT"
    READY = "READY"
    ACTIVE = "ACTIVE"
    PAUSED = "PAUSED"
    CLOSING = "CLOSING"
    CLOSED = "CLOSED"


class FlashRequestStatus(StrEnum):
    QUEUED = "QUEUED"
    PROCESSING = "PROCESSING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    UNKNOWN = "UNKNOWN"


class BookCatalogProjection(TradeBase):
    """Versioned read projection of catalog_db.books + deletion barrier anchor."""

    __tablename__ = "book_catalog_projection"
    __table_args__ = (
        CheckConstraint("published_date_precision IN ('day', 'month', 'year')", name="ck_book_proj_date_precision"),
        CheckConstraint("source_version >= 0", name="ck_book_proj_source_version"),
        Index("ix_book_proj_isbn", "isbn"),
        Index("ix_book_proj_title", "title"),
    )

    book_uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), primary_key=True)
    title: Mapped[str] = mapped_column(String, nullable=False)
    author: Mapped[str] = mapped_column(String, nullable=False)
    isbn: Mapped[str | None] = mapped_column(String(32), nullable=True)
    publisher: Mapped[str] = mapped_column(String, nullable=False)
    published_date: Mapped[date] = mapped_column(Date, nullable=False)
    published_date_precision: Mapped[str] = mapped_column(
        String(8), nullable=False, default="day", server_default=text("'day'")
    )
    page_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    language: Mapped[str] = mapped_column(String, nullable=False)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    cover_url: Mapped[str | None] = mapped_column(String(512), nullable=True)
    owner_uid: Mapped[uuid.UUID | None] = mapped_column(pg.UUID(as_uuid=True), nullable=True)
    source_version: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0, server_default=text("0"))
    deletion_barrier: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    deleted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime | None] = mapped_column(pg.TIMESTAMP, nullable=True)
    update_at: Mapped[datetime | None] = mapped_column(pg.TIMESTAMP, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class SellerProjection(TradeBase):
    """Versioned read projection of auth_db.users seller identity."""

    __tablename__ = "seller_projection"
    __table_args__ = (CheckConstraint("source_version >= 0", name="ck_seller_proj_source_version"),)

    user_uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), primary_key=True)
    username: Mapped[str] = mapped_column(String, nullable=False)
    is_verified: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, server_default=text("true"))
    source_version: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0, server_default=text("0"))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class TradeListing(TradeBase):
    __tablename__ = "listings"
    __table_args__ = (
        CheckConstraint("price_cents > 0", name="ck_listings_price_positive"),
        CheckConstraint("stock >= 0", name="ck_listings_stock_nonnegative"),
        CheckConstraint("reserved_stock >= 0", name="ck_listings_reserved_stock_nonnegative"),
        CheckConstraint("flash_stock >= 0", name="ck_listings_flash_stock"),
        CheckConstraint(
            "CAST(stock AS bigint) + reserved_stock + flash_stock <= 2147483647",
            name="ck_listings_stock_capacity",
        ),
        CheckConstraint("status IN ('ACTIVE', 'INACTIVE')", name="ck_listings_status"),
        Index(
            "uq_listings_active_seller_book",
            "seller_uid",
            "book_uid",
            unique=True,
            postgresql_where=text("status = 'ACTIVE'"),
        ),
        Index("ix_listings_seller_created_uid", "seller_uid", "created_at", "uid"),
        Index("ix_listings_book_uid", "book_uid"),
    )

    uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    book_uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), nullable=False)
    seller_uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), nullable=False)
    price_cents: Mapped[int] = mapped_column(Integer, nullable=False)
    condition: Mapped[str | None] = mapped_column(String(32), nullable=True)
    stock: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    reserved_stock: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    flash_stock: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    status: Mapped[str] = mapped_column(
        String, nullable=False, default=ListingStatus.ACTIVE, server_default=text("'ACTIVE'")
    )
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    update_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class TradeFlashActivity(TradeBase):
    __tablename__ = "flash_activities"
    __table_args__ = (
        CheckConstraint("status IN ('DRAFT','READY','ACTIVE','PAUSED','CLOSING','CLOSED')", name="ck_flash_status"),
        CheckConstraint("starts_at < ends_at AND price_cents > 0 AND generation > 0", name="ck_flash_terms"),
        CheckConstraint(
            "quota > 0 AND available >= 0 AND reserved >= 0 AND sold >= 0 AND returned >= 0",
            name="ck_flash_nonnegative",
        ),
        CheckConstraint("quota = CAST(available AS bigint) + reserved + sold + returned", name="ck_flash_balance"),
        CheckConstraint("status <> 'CLOSED' OR available = 0", name="ck_flash_closed"),
        CheckConstraint("admission_mode IN ('REDIS', 'PG_TEST')", name="ck_flash_admission_mode"),
        Index("ix_flash_listing_uid", "listing_uid"),
    )

    uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    listing_uid: Mapped[uuid.UUID] = mapped_column(
        pg.UUID(as_uuid=True), ForeignKey("listings.uid", name="fk_flash_listing", ondelete="RESTRICT"), nullable=False
    )
    status: Mapped[str] = mapped_column(String(12), nullable=False, default=FlashActivityStatus.READY)
    generation: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default=text("1"))
    admission_mode: Mapped[str] = mapped_column(String(8), nullable=False, default="REDIS", server_default=text("'REDIS'"))
    price_cents: Mapped[int] = mapped_column(Integer, nullable=False)
    quota: Mapped[int] = mapped_column(Integer, nullable=False)
    available: Mapped[int] = mapped_column(Integer, nullable=False)
    reserved: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    sold: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    returned: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    starts_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    ends_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class TradeOrder(TradeBase):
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
    flash_activity_uid: Mapped[uuid.UUID | None] = mapped_column(
        pg.UUID(as_uuid=True),
        ForeignKey("flash_activities.uid", name="fk_orders_flash_activity", ondelete="RESTRICT"),
        nullable=True,
    )
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    update_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class TradeOrderItem(TradeBase):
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
    listing_uid: Mapped[uuid.UUID] = mapped_column(
        pg.UUID(as_uuid=True), ForeignKey("listings.uid", name="fk_order_items_listing", ondelete="RESTRICT"), nullable=False
    )
    book_uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), nullable=False)
    seller_uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), nullable=False)
    book_title: Mapped[str] = mapped_column(String, nullable=False)
    unit_price_cents: Mapped[int] = mapped_column(Integer, nullable=False)
    quantity: Mapped[int] = mapped_column(Integer, nullable=False)
    total_cents: Mapped[int] = mapped_column(BigInteger, nullable=False)


class TradeOrderPayment(TradeBase):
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


class TradeFlashRequest(TradeBase):
    __tablename__ = "flash_requests"
    __table_args__ = (
        CheckConstraint("generation > 0 AND status IN ('PROCESSING','SUCCEEDED','FAILED')", name="ck_flash_request"),
        CheckConstraint("(status = 'SUCCEEDED') = (order_uid IS NOT NULL)", name="ck_flash_request_order"),
        CheckConstraint("(status = 'FAILED') = (failure_code IS NOT NULL)", name="ck_flash_request_failure"),
        UniqueConstraint("order_uid", name="uq_flash_request_order"),
        Index("ix_flash_requests_activity", "activity_uid", "generation", "uid"),
        Index("ix_flash_requests_buyer", "buyer_uid"),
    )

    uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), primary_key=True)
    activity_uid: Mapped[uuid.UUID] = mapped_column(
        pg.UUID(as_uuid=True),
        ForeignKey("flash_activities.uid", name="fk_flash_request_activity", ondelete="RESTRICT"),
        nullable=False,
    )
    buyer_uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), nullable=False)
    generation: Mapped[int] = mapped_column(Integer, nullable=False)
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(12), nullable=False)
    order_uid: Mapped[uuid.UUID | None] = mapped_column(
        pg.UUID(as_uuid=True),
        ForeignKey("orders.uid", name="fk_flash_request_order", ondelete="RESTRICT"),
        nullable=True,
    )
    failure_code: Mapped[str | None] = mapped_column(String(32), nullable=True)


class TradeOutboxEvent(TradeBase):
    __tablename__ = "outbox_events"
    __table_args__ = (
        CheckConstraint("channel IN ('LOCAL_CELERY', 'RABBITMQ')", name="ck_trade_outbox_channel"),
        CheckConstraint(
            "status IN ('PENDING', 'DELIVERED', 'PUBLISHED', 'COMPLETED', 'FAILED')",
            name="ck_trade_outbox_status",
        ),
        CheckConstraint("attempts >= 0", name="ck_trade_outbox_attempts"),
        CheckConstraint("(status = 'COMPLETED') = (completed_at IS NOT NULL)", name="ck_trade_outbox_receipt"),
        CheckConstraint("(status = 'PUBLISHED') = (published_at IS NOT NULL)", name="ck_trade_outbox_published"),
        CheckConstraint(
            "status NOT IN ('FAILED', 'COMPLETED', 'PUBLISHED') OR claim_token IS NULL",
            name="ck_trade_outbox_claim",
        ),
        Index(
            "ix_trade_outbox_due",
            "available_at",
            "event_id",
            postgresql_where=text("status IN ('PENDING', 'DELIVERED')"),
        ),
    )

    event_id: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    trace_id: Mapped[uuid.UUID | None] = mapped_column(pg.UUID(as_uuid=True), nullable=True)
    channel: Mapped[str] = mapped_column(String(16), nullable=False, default="LOCAL_CELERY", server_default=text("'LOCAL_CELERY'"))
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


class TradeInboxMessage(TradeBase):
    __tablename__ = "inbox_messages"

    consumer: Mapped[str] = mapped_column(String(64), primary_key=True)
    message_id: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), primary_key=True)
    message_type: Mapped[str] = mapped_column(String(100), nullable=False)
    payload_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    processed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
