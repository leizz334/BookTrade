"""Isolated ORM models for auth_db (independent SQLAlchemy MetaData)."""

from datetime import datetime
import uuid

from sqlalchemy import BigInteger, Boolean, CheckConstraint, DateTime, Index, Integer, String, func, text
import sqlalchemy.dialects.postgresql as pg
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class AuthBase(DeclarativeBase):
    pass


class AuthUser(AuthBase):
    __tablename__ = "users"
    __table_args__ = (
        Index("uq_users_email_normalized", text("lower(btrim(email))"), unique=True),
        Index("uq_users_username_normalized", text("lower(btrim(username))"), unique=True),
        CheckConstraint("security_version >= 1", name="ck_users_security_version"),
        CheckConstraint("profile_version >= 1", name="ck_users_profile_version"),
    )

    uid: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    username: Mapped[str] = mapped_column(String, nullable=False)
    email: Mapped[str] = mapped_column(String, nullable=False)
    first_name: Mapped[str] = mapped_column(String, nullable=False)
    last_name: Mapped[str] = mapped_column(String, nullable=False)
    role: Mapped[str] = mapped_column(String, nullable=False, server_default=text("'user'"), default="user")
    is_verified: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"), default=False)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("true"), default=True)
    password_hash: Mapped[str] = mapped_column(String, nullable=False)
    security_version: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default=text("1"), default=1)
    profile_version: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default=text("1"), default=1)
    created_at: Mapped[datetime] = mapped_column(pg.TIMESTAMP, nullable=False, default=datetime.now, server_default=func.now())
    update_at: Mapped[datetime] = mapped_column(pg.TIMESTAMP, nullable=False, default=datetime.now, server_default=func.now())


class AuthOutboxEvent(AuthBase):
    __tablename__ = "outbox_events"
    __table_args__ = (
        CheckConstraint("channel IN ('LOCAL_CELERY', 'RABBITMQ')", name="ck_auth_outbox_channel"),
        CheckConstraint(
            "status IN ('PENDING', 'DELIVERED', 'PUBLISHED', 'COMPLETED', 'FAILED')",
            name="ck_auth_outbox_status",
        ),
        CheckConstraint("attempts >= 0", name="ck_auth_outbox_attempts"),
        CheckConstraint("(status = 'COMPLETED') = (completed_at IS NOT NULL)", name="ck_auth_outbox_receipt"),
        CheckConstraint("(status = 'PUBLISHED') = (published_at IS NOT NULL)", name="ck_auth_outbox_published"),
        CheckConstraint("status NOT IN ('FAILED', 'COMPLETED', 'PUBLISHED') OR claim_token IS NULL", name="ck_auth_outbox_claim"),
        Index(
            "ix_auth_outbox_due",
            "available_at",
            "event_id",
            postgresql_where=text("status IN ('PENDING', 'DELIVERED')"),
        ),
    )

    event_id: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    trace_id: Mapped[uuid.UUID | None] = mapped_column(pg.UUID(as_uuid=True), nullable=True)
    channel: Mapped[str] = mapped_column(String(16), nullable=False, server_default=text("'LOCAL_CELERY'"), default="LOCAL_CELERY")
    routing_key: Mapped[str | None] = mapped_column(String(120), nullable=True)
    event_type: Mapped[str] = mapped_column(String(100), nullable=False)
    payload: Mapped[dict] = mapped_column(pg.JSONB, nullable=False)
    status: Mapped[str] = mapped_column(String(15), nullable=False, server_default=text("'PENDING'"), default="PENDING")
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"), default=0)
    claim_token: Mapped[uuid.UUID | None] = mapped_column(pg.UUID(as_uuid=True), nullable=True)
    available_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_error: Mapped[str | None] = mapped_column(String(32), nullable=True)


class AuthInboxMessage(AuthBase):
    __tablename__ = "inbox_messages"

    consumer: Mapped[str] = mapped_column(String(64), primary_key=True)
    message_id: Mapped[uuid.UUID] = mapped_column(pg.UUID(as_uuid=True), primary_key=True)
    message_type: Mapped[str] = mapped_column(String(100), nullable=False)
    payload_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    processed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
