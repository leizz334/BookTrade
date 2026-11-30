import uuid
from datetime import date, datetime
from enum import StrEnum
from typing import List, Optional

import sqlalchemy.dialects.postgresql as pg
from sqlalchemy import BigInteger, CheckConstraint, DateTime, ForeignKey, Index, Integer, String, UniqueConstraint, func, text
from sqlmodel import Column, Field, Relationship, SQLModel


# Unicode White_Space, matching Pydantic's strip_whitespace for tag names.
TAG_NAME_WHITESPACE_SQL = r"U&'\0009\000A\000B\000C\000D\0020\0085\00A0\1680\2000\2001\2002\2003\2004\2005\2006\2007\2008\2009\200A\2028\2029\202F\205F\3000'"


class User(SQLModel, table=True):
    __tablename__ = "users"
    __table_args__ = (
        Index("uq_users_email_normalized", text("lower(btrim(email))"), unique=True),
        Index("uq_users_username_normalized", text("lower(btrim(username))"), unique=True),
    )
    uid: uuid.UUID = Field(
        sa_column=Column(pg.UUID, nullable=False, primary_key=True, default=uuid.uuid4)
    )
    username: str
    email: str
    first_name: str
    last_name: str
    role: str = Field(
        sa_column=Column(pg.VARCHAR, nullable=False, server_default="user")
    )
    is_verified: bool = Field(default=False)
    password_hash: str = Field(
        sa_column=Column(pg.VARCHAR, nullable=False), exclude=True
    )
    created_at: datetime = Field(sa_column=Column(pg.TIMESTAMP, default=datetime.now))
    update_at: datetime = Field(sa_column=Column(pg.TIMESTAMP, default=datetime.now))
    books: List["Book"] = Relationship(
        back_populates="user", sa_relationship_kwargs={"lazy": "selectin"}
    )
    reviews: List["Review"] = Relationship(
        back_populates="user", sa_relationship_kwargs={"lazy": "selectin"}
    )

    def __repr__(self):
        return f"<User {self.username}>"


class BookTag(SQLModel, table=True):
    book_id: uuid.UUID = Field(sa_column=Column(pg.UUID, ForeignKey("books.uid", ondelete="CASCADE"), primary_key=True))
    tag_id: uuid.UUID = Field(sa_column=Column(pg.UUID, ForeignKey("tags.uid", ondelete="CASCADE"), primary_key=True))


class Tag(SQLModel, table=True):
    __tablename__ = "tags"
    __table_args__ = (Index("uq_tags_name_normalized", text(f"lower(btrim(name, {TAG_NAME_WHITESPACE_SQL}))"), unique=True),)
    uid: uuid.UUID = Field(
        sa_column=Column(pg.UUID, nullable=False, primary_key=True, default=uuid.uuid4)
    )
    name: str = Field(sa_column=Column(pg.VARCHAR, nullable=False))
    created_at: datetime = Field(sa_column=Column(pg.TIMESTAMP, default=datetime.now))
    books: List["Book"] = Relationship(
        link_model=BookTag,
        back_populates="tags",
        sa_relationship_kwargs={"lazy": "selectin"},
    )

    def __repr__(self) -> str:
        return f"<Tag {self.name}>"


class Book(SQLModel, table=True):
    __tablename__ = "books"
    __table_args__ = (
        Index("ix_books_catalog_order", text("created_at DESC NULLS LAST"), text("uid DESC")),
        Index("uq_books_isbn_not_null", "isbn", unique=True, postgresql_where=text("isbn IS NOT NULL")),
        CheckConstraint("published_date_precision IN ('day', 'month', 'year')", name="ck_books_published_date_precision"),
    )
    uid: uuid.UUID = Field(
        sa_column=Column(pg.UUID, nullable=False, primary_key=True, default=uuid.uuid4)
    )
    title: str
    author: str
    publisher: str
    published_date: date
    published_date_precision: str = Field(
        default="day", sa_column=Column(String(8), nullable=False, server_default=text("'day'")),
    )
    page_count: Optional[int] = Field(default=None, sa_column=Column(Integer, nullable=True))
    language: str
    isbn: Optional[str] = Field(default=None, sa_column=Column(String(32), nullable=True))
    description: Optional[str] = Field(default=None, sa_column=Column(pg.TEXT, nullable=True))
    cover_url: Optional[str] = Field(default=None, sa_column=Column(String(512), nullable=True))
    user_uid: Optional[uuid.UUID] = Field(default=None, foreign_key="users.uid")
    created_at: datetime = Field(sa_column=Column(pg.TIMESTAMP, default=datetime.now))
    update_at: datetime = Field(sa_column=Column(pg.TIMESTAMP, default=datetime.now))
    user: Optional[User] = Relationship(back_populates="books")
    reviews: List["Review"] = Relationship(
        back_populates="book", sa_relationship_kwargs={"lazy": "selectin", "passive_deletes": "all"}
    )
    tags: List[Tag] = Relationship(
        link_model=BookTag,
        back_populates="books",
        sa_relationship_kwargs={"lazy": "selectin"},
    )

    def __repr__(self):
        return f"<Book {self.title}>"


class Review(SQLModel, table=True):
    __tablename__ = "reviews"
    uid: uuid.UUID = Field(
        sa_column=Column(pg.UUID, nullable=False, primary_key=True, default=uuid.uuid4)
    )
    rating: int = Field(ge=1, le=5)
    review_text: str = Field(sa_column=Column(pg.VARCHAR, nullable=False))
    user_uid: Optional[uuid.UUID] = Field(default=None, foreign_key="users.uid")
    book_uid: Optional[uuid.UUID] = Field(
        default=None, sa_column=Column(pg.UUID, ForeignKey("books.uid", ondelete="CASCADE"), nullable=True)
    )
    created_at: datetime = Field(sa_column=Column(pg.TIMESTAMP, default=datetime.now))
    update_at: datetime = Field(sa_column=Column(pg.TIMESTAMP, default=datetime.now))
    user: Optional[User] = Relationship(back_populates="reviews")
    book: Optional[Book] = Relationship(back_populates="reviews")

    def __repr__(self):
        return f"<Review for book {self.book_uid} by user {self.user_uid}>"



class ListingStatus(StrEnum):
    ACTIVE = "ACTIVE"
    INACTIVE = "INACTIVE"


class Listing(SQLModel, table=True):
    __tablename__ = "listings"
    __table_args__ = (
        CheckConstraint("price_cents > 0", name="ck_listings_price_positive"),
        CheckConstraint("stock >= 0", name="ck_listings_stock_nonnegative"),
        CheckConstraint("reserved_stock >= 0", name="ck_listings_reserved_stock_nonnegative"),
        CheckConstraint("flash_stock >= 0", name="ck_listings_flash_stock"),
        CheckConstraint("CAST(stock AS bigint) + reserved_stock + flash_stock <= 2147483647",
                        name="ck_listings_stock_capacity"),
        CheckConstraint("status IN ('ACTIVE', 'INACTIVE')", name="ck_listings_status"),
        Index(
            "uq_listings_active_seller_book", "seller_uid", "book_uid", unique=True,
            postgresql_where=text("status = 'ACTIVE'"),
        ),
        Index("ix_listings_seller_created_uid", "seller_uid", "created_at", "uid"),
        Index("ix_listings_book_uid", "book_uid"),
    )

    uid: uuid.UUID = Field(
        sa_column=Column(pg.UUID, nullable=False, primary_key=True, default=uuid.uuid4)
    )
    book_uid: uuid.UUID = Field(
        sa_column=Column(
            pg.UUID, ForeignKey("books.uid", name="fk_listings_book", ondelete="RESTRICT"), nullable=False
        )
    )
    seller_uid: uuid.UUID = Field(
        sa_column=Column(
            pg.UUID, ForeignKey("users.uid", name="fk_listings_seller", ondelete="RESTRICT"), nullable=False
        )
    )
    price_cents: int
    condition: Optional[str] = Field(default=None, sa_column=Column(String(32), nullable=True))
    stock: int = Field(default=0, sa_column=Column(Integer, nullable=False, server_default="0"))
    reserved_stock: int = Field(default=0, sa_column=Column(Integer, nullable=False, server_default="0"))
    flash_stock: int = Field(default=0, sa_column=Column(Integer, nullable=False, server_default="0"))
    status: str = Field(
        default=ListingStatus.ACTIVE,
        sa_column=Column(pg.VARCHAR, nullable=False, server_default=ListingStatus.ACTIVE),
    )
    created_at: datetime = Field(
        sa_column=Column(DateTime(timezone=True), nullable=False, server_default=func.now())
    )
    update_at: datetime = Field(
        sa_column=Column(DateTime(timezone=True), nullable=False, server_default=func.now())
    )



class OrderStatus(StrEnum):
    PENDING_PAYMENT = "PENDING_PAYMENT"
    PAID = "PAID"
    CANCELLED = "CANCELLED"


class Order(SQLModel, table=True):
    __tablename__ = "orders"
    __table_args__ = (
        UniqueConstraint("buyer_uid", "idempotency_key", name="uq_orders_buyer_idempotency_key"),
        UniqueConstraint("flash_activity_uid", "buyer_uid", name="uq_orders_flash_buyer"),
        CheckConstraint("(flash_activity_uid IS NULL) <> (idempotency_key IS NULL)", name="ck_orders_source"),
        CheckConstraint("status IN ('PENDING_PAYMENT', 'PAID', 'CANCELLED')", name="ck_orders_status"),
        CheckConstraint("expires_at > created_at", name="ck_orders_expiry"),
        Index("ix_orders_buyer_created_uid", "buyer_uid", "created_at", "uid"),
        Index(
            "ix_orders_pending_expiry", "expires_at", "uid",
            postgresql_where=text("status = 'PENDING_PAYMENT'"),
        ),
    )

    uid: uuid.UUID = Field(
        sa_column=Column(pg.UUID, nullable=False, primary_key=True, default=uuid.uuid4)
    )
    buyer_uid: uuid.UUID = Field(
        sa_column=Column(
            pg.UUID, ForeignKey("users.uid", name="fk_orders_buyer", ondelete="RESTRICT"), nullable=False
        )
    )
    idempotency_key: str | None = Field(default=None, sa_column=Column(String(128)))
    flash_activity_uid: uuid.UUID | None = Field(default=None, sa_column=Column(
        pg.UUID, ForeignKey("flash_activities.uid", name="fk_orders_flash_activity", ondelete="RESTRICT"),
    ))
    request_hash: str = Field(sa_column=Column(String(64), nullable=False))
    status: str = Field(sa_column=Column(String, nullable=False))
    created_at: datetime = Field(sa_column=Column(DateTime(timezone=True), nullable=False))
    update_at: datetime = Field(sa_column=Column(DateTime(timezone=True), nullable=False))
    expires_at: datetime = Field(sa_column=Column(DateTime(timezone=True), nullable=False))


class OrderItem(SQLModel, table=True):
    __tablename__ = "order_items"
    __table_args__ = (
        CheckConstraint("quantity > 0", name="ck_order_items_quantity"),
        CheckConstraint("unit_price_cents > 0", name="ck_order_items_price"),
        CheckConstraint("total_cents = CAST(unit_price_cents AS bigint) * quantity", name="ck_order_items_total"),
        Index("ix_order_items_listing_uid", "listing_uid"),
    )

    order_uid: uuid.UUID = Field(
        sa_column=Column(
            pg.UUID, ForeignKey("orders.uid", name="fk_order_items_order", ondelete="CASCADE"), primary_key=True
        )
    )
    listing_uid: uuid.UUID = Field(
        sa_column=Column(
            pg.UUID, ForeignKey("listings.uid", name="fk_order_items_listing", ondelete="RESTRICT"), nullable=False
        )
    )
    book_uid: uuid.UUID
    seller_uid: uuid.UUID
    book_title: str
    unit_price_cents: int
    quantity: int
    total_cents: int = Field(sa_column=Column(BigInteger, nullable=False))



class OrderPayment(SQLModel, table=True):
    __tablename__ = "order_payments"
    __table_args__ = (
        UniqueConstraint("order_uid", name="uq_order_payments_order_uid"),
        CheckConstraint("amount_cents > 0", name="ck_order_payments_amount"),
    )

    txn_id: str = Field(sa_column=Column(String(128), primary_key=True))
    order_uid: uuid.UUID = Field(
        sa_column=Column(
            pg.UUID, ForeignKey("orders.uid", name="fk_order_payments_order", ondelete="CASCADE"), nullable=False
        )
    )
    amount_cents: int = Field(sa_column=Column(BigInteger, nullable=False))
    paid_at: datetime = Field(sa_column=Column(DateTime(timezone=True), nullable=False))


class OutboxEvent(SQLModel, table=True):
    __tablename__ = "outbox_events"
    __table_args__ = (
        CheckConstraint("status IN ('PENDING', 'DELIVERED', 'COMPLETED', 'FAILED')", name="ck_outbox_status"),
        CheckConstraint("attempts >= 0", name="ck_outbox_attempts"),
        CheckConstraint("(status = 'COMPLETED') = (completed_at IS NOT NULL)", name="ck_outbox_receipt"),
        CheckConstraint("status NOT IN ('FAILED', 'COMPLETED') OR claim_token IS NULL", name="ck_outbox_claim"),
        Index("ix_outbox_due", "available_at", "event_id", postgresql_where=text("status IN ('PENDING', 'DELIVERED')")),
    )

    event_id: uuid.UUID = Field(default_factory=uuid.uuid4, sa_column=Column(pg.UUID, primary_key=True))
    trace_id: uuid.UUID | None = Field(default=None, sa_column=Column(pg.UUID))
    event_type: str = Field(sa_column=Column(String(100), nullable=False))
    payload: dict = Field(sa_column=Column(pg.JSONB, nullable=False))
    status: str = Field(default="PENDING", sa_column=Column(String(15), nullable=False, server_default="PENDING"))
    attempts: int = Field(default=0, sa_column=Column(Integer, nullable=False, server_default="0"))
    claim_token: uuid.UUID | None = Field(default=None, sa_column=Column(pg.UUID))
    available_at: datetime | None = Field(
        default=None, sa_column=Column(DateTime(timezone=True), nullable=False, server_default=func.now()),
    )
    created_at: datetime | None = Field(
        default=None, sa_column=Column(DateTime(timezone=True), nullable=False, server_default=func.now()),
    )
    completed_at: datetime | None = Field(default=None, sa_column=Column(DateTime(timezone=True)))
    last_error: str | None = Field(default=None, sa_column=Column(String(32)))


class FlashActivityStatus(StrEnum):
    DRAFT = "DRAFT"
    READY = "READY"
    ACTIVE = "ACTIVE"
    PAUSED = "PAUSED"
    CLOSING = "CLOSING"
    CLOSED = "CLOSED"


class FlashActivity(SQLModel, table=True):
    __tablename__ = "flash_activities"
    __table_args__ = (
        CheckConstraint("status IN ('DRAFT','READY','ACTIVE','PAUSED','CLOSING','CLOSED')", name="ck_flash_status"),
        CheckConstraint("starts_at < ends_at AND price_cents > 0 AND generation > 0", name="ck_flash_terms"),
        CheckConstraint("quota > 0 AND available >= 0 AND reserved >= 0 AND sold >= 0 AND returned >= 0",
                        name="ck_flash_nonnegative"),
        CheckConstraint("quota = CAST(available AS bigint) + reserved + sold + returned", name="ck_flash_balance"),
        CheckConstraint("status <> 'CLOSED' OR available = 0", name="ck_flash_closed"),
        CheckConstraint("admission_mode IN ('REDIS', 'PG_TEST')", name="ck_flash_admission_mode"),
        Index("ix_flash_listing_uid", "listing_uid"),
    )

    uid: uuid.UUID = Field(default_factory=uuid.uuid4, sa_column=Column(pg.UUID, primary_key=True))
    listing_uid: uuid.UUID = Field(sa_column=Column(
        pg.UUID, ForeignKey("listings.uid", name="fk_flash_listing", ondelete="RESTRICT"), nullable=False,
    ))
    status: str = Field(default=FlashActivityStatus.READY, sa_column=Column(String(12), nullable=False))
    generation: int = Field(default=1)
    admission_mode: str = Field(default="REDIS", sa_column=Column(String(8), nullable=False, server_default="REDIS"))
    price_cents: int
    quota: int
    available: int
    reserved: int = Field(default=0)
    sold: int = Field(default=0)
    returned: int = Field(default=0)
    starts_at: datetime = Field(sa_column=Column(DateTime(timezone=True), nullable=False))
    ends_at: datetime = Field(sa_column=Column(DateTime(timezone=True), nullable=False))


class FlashRequestStatus(StrEnum):
    QUEUED = "QUEUED"
    PROCESSING = "PROCESSING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    UNKNOWN = "UNKNOWN"


class FlashRequest(SQLModel, table=True):
    __tablename__ = "flash_requests"
    __table_args__ = (
        CheckConstraint("generation > 0 AND status IN ('PROCESSING','SUCCEEDED','FAILED')", name="ck_flash_request"),
        CheckConstraint("(status = 'SUCCEEDED') = (order_uid IS NOT NULL)", name="ck_flash_request_order"),
        CheckConstraint("(status = 'FAILED') = (failure_code IS NOT NULL)", name="ck_flash_request_failure"),
        UniqueConstraint("order_uid", name="uq_flash_request_order"),
        Index("ix_flash_requests_activity", "activity_uid", "generation", "uid"),
        Index("ix_flash_requests_buyer", "buyer_uid"),
    )

    uid: uuid.UUID = Field(sa_column=Column(pg.UUID, primary_key=True))
    activity_uid: uuid.UUID = Field(sa_column=Column(
        pg.UUID, ForeignKey("flash_activities.uid", name="fk_flash_request_activity", ondelete="RESTRICT"), nullable=False,
    ))
    buyer_uid: uuid.UUID = Field(sa_column=Column(
        pg.UUID, ForeignKey("users.uid", name="fk_flash_request_buyer", ondelete="RESTRICT"), nullable=False,
    ))
    generation: int
    request_hash: str = Field(sa_column=Column(String(64), nullable=False))
    status: str = Field(sa_column=Column(String(12), nullable=False))
    order_uid: uuid.UUID | None = Field(default=None, sa_column=Column(
        pg.UUID, ForeignKey("orders.uid", name="fk_flash_request_order", ondelete="RESTRICT"),
    ))
    failure_code: str | None = Field(default=None, sa_column=Column(String(32)))


class BookFavorite(SQLModel, table=True):
    __tablename__ = "book_favorites"
    __table_args__ = (
        Index("ix_book_favorites_user_page", "user_uid", "created_at", "book_uid"),
        Index("ix_book_favorites_book", "book_uid"),
    )

    user_uid: uuid.UUID = Field(sa_column=Column(
        pg.UUID, ForeignKey("users.uid", ondelete="CASCADE", name="fk_favorites_user"), primary_key=True,
    ))
    book_uid: uuid.UUID = Field(sa_column=Column(
        pg.UUID, ForeignKey("books.uid", ondelete="CASCADE", name="fk_favorites_book"), primary_key=True,
    ))
    created_at: datetime = Field(sa_column=Column(DateTime(timezone=True), nullable=False, server_default=func.now()))
