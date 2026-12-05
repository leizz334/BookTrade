"""Isolated ORM models for catalog_db (independent SQLAlchemy MetaData)."""

from datetime import date, datetime
from enum import StrEnum
import uuid

from sqlalchemy import BigInteger, CheckConstraint, Date, DateTime, ForeignKey, Index, Integer, String, Text, func, text
import sqlalchemy.dialects.postgresql as pg
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship

TAG_NAME_WHITESPACE_SQL = (
    r"U&'\0009\000A\000B\000C\000D\0020\0085\00A0\1680\2000\2001\2002\2003\2004\2005\2006\2007\2008\2009\200A\2028\2029\202F\205F\3000'"
)


class CatalogBase(DeclarativeBase):
    pass


class BookLifecycleStatus(StrEnum):
    ACTIVE = "ACTIVE"
    DELETING = "DELETING"


class CatalogBookTag(CatalogBase):
    __tablename__ = "book_tags"

    book_id: Mapped[uuid.UUID] = mapped_column(
        pg.UUID(as_uuid=True), ForeignKey("books.uid", ondelete="CASCADE"), primary_key=True
    )
    tag_id: Mapped[uuid.UUID] = mapped_column(
        pg.UUID(as_uuid=True), ForeignKey("tags.uid", ondelete="CASCADE"), primary_key=True
    )


class CatalogTag(CatalogBase):
    __tablename__ = "tags"
    __table_args__ = (
        Index("uq_tags_name_normalized", text(f"lower(btrim(name, {TAG_NAME_WHITESPACE_SQL}))"), unique=True),
    )

    uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    name: Mapped[str] = mapped_column(String, nullable=False)
    created_at: Mapped[datetime] = mapped_column(pg.TIMESTAMP, nullable=False, default=datetime.now, server_default=func.now())
    books: Mapped[list["CatalogBook"]] = relationship(
        secondary="book_tags", back_populates="tags", lazy="selectin"
    )


class CatalogBook(CatalogBase):
    __tablename__ = "books"
    __table_args__ = (
        Index("ix_books_catalog_order", text("created_at DESC NULLS LAST"), text("uid DESC")),
        Index("uq_books_isbn_not_null", "isbn", unique=True, postgresql_where=text("isbn IS NOT NULL")),
        Index("ix_books_deleting", "deleting_since", "uid", postgresql_where=text("lifecycle_status = 'DELETING'")),
        CheckConstraint("published_date_precision IN ('day', 'month', 'year')", name="ck_books_published_date_precision"),
        CheckConstraint("lifecycle_status IN ('ACTIVE', 'DELETING')", name="ck_books_lifecycle_status"),
        CheckConstraint("catalog_version >= 1", name="ck_books_catalog_version"),
    )

    uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    title: Mapped[str] = mapped_column(String, nullable=False)
    author: Mapped[str] = mapped_column(String, nullable=False)
    publisher: Mapped[str] = mapped_column(String, nullable=False)
    published_date: Mapped[date] = mapped_column(Date, nullable=False)
    published_date_precision: Mapped[str] = mapped_column(
        String(8), nullable=False, default="day", server_default=text("'day'")
    )
    page_count: Mapped[int | None] = mapped_column(Integer, nullable=True, default=None)
    language: Mapped[str] = mapped_column(String, nullable=False)
    isbn: Mapped[str | None] = mapped_column(String(32), nullable=True, default=None)
    description: Mapped[str | None] = mapped_column(Text, nullable=True, default=None)
    cover_url: Mapped[str | None] = mapped_column(String(512), nullable=True, default=None)
    user_uid: Mapped[uuid.UUID | None] = mapped_column(pg.UUID(as_uuid=True), nullable=True, default=None)
    lifecycle_status: Mapped[str] = mapped_column(
        String(12), nullable=False, default=BookLifecycleStatus.ACTIVE, server_default=text("'ACTIVE'")
    )
    catalog_version: Mapped[int] = mapped_column(BigInteger, nullable=False, default=1, server_default=text("1"))
    deleting_since: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, default=None)
    created_at: Mapped[datetime] = mapped_column(pg.TIMESTAMP, nullable=False, default=datetime.now, server_default=func.now())
    update_at: Mapped[datetime] = mapped_column(pg.TIMESTAMP, nullable=False, default=datetime.now, server_default=func.now())

    reviews: Mapped[list["CatalogReview"]] = relationship(
        back_populates="book", lazy="selectin", passive_deletes=True
    )
    tags: Mapped[list[CatalogTag]] = relationship(
        secondary="book_tags", back_populates="books", lazy="selectin"
    )


class CatalogReview(CatalogBase):
    __tablename__ = "reviews"
    __table_args__ = (
        CheckConstraint("rating >= 1 AND rating <= 5", name="ck_reviews_rating"),
        Index("ix_reviews_user_uid", "user_uid"),
        Index("ix_reviews_book_uid", "book_uid"),
    )

    uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    rating: Mapped[int] = mapped_column(Integer, nullable=False)
    review_text: Mapped[str] = mapped_column(String, nullable=False)
    user_uid: Mapped[uuid.UUID | None] = mapped_column(pg.UUID(as_uuid=True), nullable=True, default=None)
    book_uid: Mapped[uuid.UUID | None] = mapped_column(
        pg.UUID(as_uuid=True), ForeignKey("books.uid", ondelete="CASCADE"), nullable=True, default=None
    )
    created_at: Mapped[datetime] = mapped_column(pg.TIMESTAMP, nullable=False, default=datetime.now, server_default=func.now())
    update_at: Mapped[datetime] = mapped_column(pg.TIMESTAMP, nullable=False, default=datetime.now, server_default=func.now())

    book: Mapped[CatalogBook | None] = relationship(back_populates="reviews")


class CatalogBookFavorite(CatalogBase):
    __tablename__ = "book_favorites"
    __table_args__ = (
        Index("ix_book_favorites_user_page", "user_uid", "created_at", "book_uid"),
        Index("ix_book_favorites_book", "book_uid"),
    )

    user_uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), primary_key=True)
    book_uid: Mapped[uuid.UUID] = mapped_column(
        pg.UUID(as_uuid=True), ForeignKey("books.uid", ondelete="CASCADE", name="fk_favorites_book"), primary_key=True
    )
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class CatalogOutboxEvent(CatalogBase):
    __tablename__ = "outbox_events"
    __table_args__ = (
        CheckConstraint("channel IN ('LOCAL_CELERY', 'RABBITMQ')", name="ck_catalog_outbox_channel"),
        CheckConstraint(
            "status IN ('PENDING', 'DELIVERED', 'PUBLISHED', 'COMPLETED', 'FAILED')",
            name="ck_catalog_outbox_status",
        ),
        CheckConstraint("attempts >= 0", name="ck_catalog_outbox_attempts"),
        CheckConstraint("(status = 'COMPLETED') = (completed_at IS NOT NULL)", name="ck_catalog_outbox_receipt"),
        CheckConstraint("(status = 'PUBLISHED') = (published_at IS NOT NULL)", name="ck_catalog_outbox_published"),
        CheckConstraint("status NOT IN ('FAILED', 'COMPLETED', 'PUBLISHED') OR claim_token IS NULL", name="ck_catalog_outbox_claim"),
        Index(
            "ix_catalog_outbox_due",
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


class CatalogInboxMessage(CatalogBase):
    __tablename__ = "inbox_messages"

    consumer: Mapped[str] = mapped_column(String(64), primary_key=True)
    message_id: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), primary_key=True)
    message_type: Mapped[str] = mapped_column(String(100), nullable=False)
    payload_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    processed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
