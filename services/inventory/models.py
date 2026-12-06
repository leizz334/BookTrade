"""Isolated ORM models for inventory_db (independent InventoryBase MetaData, zero cross-DB FKs)."""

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


class InventoryBase(DeclarativeBase):
    pass


class ListingStatus(StrEnum):
    ACTIVE = "ACTIVE"
    INACTIVE = "INACTIVE"


class ReservationStatus(StrEnum):
    RESERVED = "RESERVED"
    COMMITTED = "COMMITTED"
    RELEASED = "RELEASED"
    REJECTED = "REJECTED"


class FlashActivityStatus(StrEnum):
    DRAFT = "DRAFT"
    READY = "READY"
    ACTIVE = "ACTIVE"
    PAUSED = "PAUSED"
    CLOSING = "CLOSING"
    CLOSED = "CLOSED"


class FlashRequestStatus(StrEnum):
    PREPARING = "PREPARING"
    QUEUED = "QUEUED"
    PROCESSING = "PROCESSING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    UNKNOWN = "UNKNOWN"


class BookCatalogProjection(InventoryBase):
    """Versioned read projection of catalog_db.books + deletion barrier row-lock anchor."""

    __tablename__ = "book_catalog_projection"
    __table_args__ = (
        CheckConstraint("published_date_precision IN ('day', 'month', 'year')", name="ck_inv_book_proj_precision"),
        CheckConstraint("source_version >= 0", name="ck_inv_book_proj_source_version"),
        Index("ix_inv_book_proj_isbn", "isbn"),
        Index("ix_inv_book_proj_title", "title"),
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


class SellerProjection(InventoryBase):
    """Versioned read projection of auth_db.users seller identity."""

    __tablename__ = "seller_projection"
    __table_args__ = (CheckConstraint("source_version >= 0", name="ck_inv_seller_proj_source_version"),)

    user_uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), primary_key=True)
    username: Mapped[str] = mapped_column(String, nullable=False)
    is_verified: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, server_default=text("true"))
    source_version: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0, server_default=text("0"))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class InventoryListing(InventoryBase):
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


class InventoryFlashActivity(InventoryBase):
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


class InventoryFlashRequest(InventoryBase):
    """Flash request journal owned by inventory_db (zero cross-DB FK to order_db.orders)."""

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
    order_uid: Mapped[uuid.UUID | None] = mapped_column(pg.UUID(as_uuid=True), nullable=True)
    failure_code: Mapped[str | None] = mapped_column(String(32), nullable=True)


class InventoryReservation(InventoryBase):
    """Idempotent stock reservation ledger with mutually exclusive states & cancel tombstones."""

    __tablename__ = "inventory_reservations"
    __table_args__ = (
        UniqueConstraint("order_uid", name="uq_inv_reservations_order_uid"),
        CheckConstraint("quantity > 0", name="ck_inv_res_quantity"),
        CheckConstraint(
            "status IN ('RESERVED', 'COMMITTED', 'RELEASED', 'REJECTED')",
            name="ck_inv_res_status",
        ),
        CheckConstraint(
            "(status IN ('RESERVED', 'COMMITTED') AND unit_price_cents > 0) "
            "OR (status IN ('RELEASED', 'REJECTED') AND unit_price_cents >= 0)",
            name="ck_inv_res_price",
        ),
        CheckConstraint(
            "(status = 'REJECTED') = (failure_code IS NOT NULL)",
            name="ck_inv_res_failure_code",
        ),
        Index("ix_inv_res_listing_status", "listing_uid", "status"),
        Index("ix_inv_res_activity_status", "activity_uid", "status"),
        Index(
            "ix_inv_res_reserved_created",
            "created_at",
            "reservation_id",
            postgresql_where=text("status = 'RESERVED'"),
        ),
    )

    reservation_id: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), primary_key=True)
    order_uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), nullable=False)
    buyer_uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), nullable=False)
    listing_uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), nullable=False)
    activity_uid: Mapped[uuid.UUID | None] = mapped_column(
        pg.UUID(as_uuid=True),
        ForeignKey("flash_activities.uid", name="fk_inv_res_activity", ondelete="RESTRICT"),
        nullable=True,
    )
    generation: Mapped[int | None] = mapped_column(Integer, nullable=True)
    quantity: Mapped[int] = mapped_column(Integer, nullable=False)
    unit_price_cents: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    book_uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), nullable=False)
    seller_uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), nullable=False)
    book_title: Mapped[str] = mapped_column(String, nullable=False, default="", server_default=text("''"))
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    cancel_tombstone: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    failure_code: Mapped[str | None] = mapped_column(String(48), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    settled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class InventoryOutboxEvent(InventoryBase):
    __tablename__ = "outbox_events"
    __table_args__ = (
        CheckConstraint("channel IN ('LOCAL_CELERY', 'RABBITMQ')", name="ck_inv_outbox_channel"),
        CheckConstraint(
            "status IN ('PENDING', 'DELIVERED', 'PUBLISHED', 'COMPLETED', 'FAILED')",
            name="ck_inv_outbox_status",
        ),
        CheckConstraint("attempts >= 0", name="ck_inv_outbox_attempts"),
        CheckConstraint("(status = 'COMPLETED') = (completed_at IS NOT NULL)", name="ck_inv_outbox_receipt"),
        CheckConstraint("(status = 'PUBLISHED') = (published_at IS NOT NULL)", name="ck_inv_outbox_published"),
        CheckConstraint(
            "status NOT IN ('FAILED', 'COMPLETED', 'PUBLISHED') OR claim_token IS NULL",
            name="ck_inv_outbox_claim",
        ),
        Index(
            "ix_inv_outbox_due",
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


class InventoryInboxMessage(InventoryBase):
    __tablename__ = "inbox_messages"

    consumer: Mapped[str] = mapped_column(String(64), primary_key=True)
    message_id: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), primary_key=True)
    message_type: Mapped[str] = mapped_column(String(100), nullable=False)
    payload_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    processed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
