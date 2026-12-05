"""Auth Service initial schema: users, outbox_events, inbox_messages.

Revision ID: bt3_auth_0001
Revises:
Create Date: 2026-12-05 14:20:00
"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql as pg

revision: str = "bt3_auth_0001"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "users",
        sa.Column("uid", pg.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("username", sa.String(), nullable=False),
        sa.Column("email", sa.String(), nullable=False),
        sa.Column("first_name", sa.String(), nullable=False),
        sa.Column("last_name", sa.String(), nullable=False),
        sa.Column("role", sa.String(), nullable=False, server_default=sa.text("'user'")),
        sa.Column("is_verified", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column("password_hash", sa.String(), nullable=False),
        sa.Column("security_version", sa.BigInteger(), nullable=False, server_default=sa.text("1")),
        sa.Column("profile_version", sa.BigInteger(), nullable=False, server_default=sa.text("1")),
        sa.Column("created_at", pg.TIMESTAMP(), nullable=False, server_default=sa.func.now()),
        sa.Column("update_at", pg.TIMESTAMP(), nullable=False, server_default=sa.func.now()),
        sa.CheckConstraint("security_version >= 1", name="ck_users_security_version"),
        sa.CheckConstraint("profile_version >= 1", name="ck_users_profile_version"),
    )
    op.create_index("uq_users_email_normalized", "users", [sa.text("lower(btrim(email))")], unique=True)
    op.create_index("uq_users_username_normalized", "users", [sa.text("lower(btrim(username))")], unique=True)

    op.create_table(
        "outbox_events",
        sa.Column("event_id", pg.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("trace_id", pg.UUID(as_uuid=True), nullable=True),
        sa.Column("channel", sa.String(16), nullable=False, server_default=sa.text("'LOCAL_CELERY'")),
        sa.Column("routing_key", sa.String(120), nullable=True),
        sa.Column("event_type", sa.String(100), nullable=False),
        sa.Column("payload", pg.JSONB(), nullable=False),
        sa.Column("status", sa.String(15), nullable=False, server_default=sa.text("'PENDING'")),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("claim_token", pg.UUID(as_uuid=True), nullable=True),
        sa.Column("available_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_error", sa.String(32), nullable=True),
        sa.CheckConstraint("channel IN ('LOCAL_CELERY', 'RABBITMQ')", name="ck_auth_outbox_channel"),
        sa.CheckConstraint(
            "status IN ('PENDING', 'DELIVERED', 'PUBLISHED', 'COMPLETED', 'FAILED')",
            name="ck_auth_outbox_status",
        ),
        sa.CheckConstraint("attempts >= 0", name="ck_auth_outbox_attempts"),
        sa.CheckConstraint("(status = 'COMPLETED') = (completed_at IS NOT NULL)", name="ck_auth_outbox_receipt"),
        sa.CheckConstraint("(status = 'PUBLISHED') = (published_at IS NOT NULL)", name="ck_auth_outbox_published"),
        sa.CheckConstraint(
            "status NOT IN ('FAILED', 'COMPLETED', 'PUBLISHED') OR claim_token IS NULL",
            name="ck_auth_outbox_claim",
        ),
    )
    op.create_index(
        "ix_auth_outbox_due",
        "outbox_events",
        ["available_at", "event_id"],
        postgresql_where=sa.text("status IN ('PENDING', 'DELIVERED')"),
    )

    op.create_table(
        "inbox_messages",
        sa.Column("consumer", sa.String(64), primary_key=True, nullable=False),
        sa.Column("message_id", pg.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("message_type", sa.String(100), nullable=False),
        sa.Column("payload_hash", sa.String(64), nullable=False),
        sa.Column("received_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("processed_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
    )


def downgrade() -> None:
    op.drop_table("inbox_messages")
    op.drop_index("ix_auth_outbox_due", table_name="outbox_events")
    op.drop_table("outbox_events")
    op.drop_index("uq_users_username_normalized", table_name="users")
    op.drop_index("uq_users_email_normalized", table_name="users")
    op.drop_table("users")
