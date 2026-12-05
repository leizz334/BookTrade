"""Initial order_db schema: strict orders, order_items, order_payments, independent saga_operations, outbox & inbox.

Revision ID: bt3_order_0001
Revises:
Create Date: 2026-12-06
"""

from collections.abc import Sequence

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision: str = "bt3_order_0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "orders",
        sa.Column("uid", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("buyer_uid", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("idempotency_key", sa.String(length=128), nullable=True),
        sa.Column("flash_activity_uid", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("request_hash", sa.String(length=64), nullable=False),
        sa.Column("status", sa.String(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("update_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("buyer_uid", "idempotency_key", name="uq_orders_buyer_idempotency_key"),
        sa.UniqueConstraint("flash_activity_uid", "buyer_uid", name="uq_orders_flash_buyer"),
        sa.CheckConstraint("(flash_activity_uid IS NULL) <> (idempotency_key IS NULL)", name="ck_orders_source"),
        sa.CheckConstraint("status IN ('PENDING_PAYMENT', 'PAID', 'CANCELLED')", name="ck_orders_status"),
        sa.CheckConstraint("expires_at > created_at", name="ck_orders_expiry"),
    )
    op.create_index("ix_orders_buyer_created_uid", "orders", ["buyer_uid", "created_at", "uid"])
    op.create_index(
        "ix_orders_pending_expiry",
        "orders",
        ["expires_at", "uid"],
        postgresql_where=sa.text("status = 'PENDING_PAYMENT'"),
    )

    op.create_table(
        "order_items",
        sa.Column("order_uid", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("listing_uid", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("book_uid", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("seller_uid", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("book_title", sa.String(), nullable=False),
        sa.Column("unit_price_cents", sa.Integer(), nullable=False),
        sa.Column("quantity", sa.Integer(), nullable=False),
        sa.Column("total_cents", sa.BigInteger(), nullable=False),
        sa.ForeignKeyConstraint(["order_uid"], ["orders.uid"], name="fk_order_items_order", ondelete="CASCADE"),
        sa.CheckConstraint("quantity > 0", name="ck_order_items_quantity"),
        sa.CheckConstraint("unit_price_cents > 0", name="ck_order_items_price"),
        sa.CheckConstraint("total_cents = CAST(unit_price_cents AS bigint) * quantity", name="ck_order_items_total"),
    )
    op.create_index("ix_order_items_listing_uid", "order_items", ["listing_uid"])

    op.create_table(
        "order_payments",
        sa.Column("txn_id", sa.String(length=128), primary_key=True, nullable=False),
        sa.Column("order_uid", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("amount_cents", sa.BigInteger(), nullable=False),
        sa.Column("paid_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["order_uid"], ["orders.uid"], name="fk_order_payments_order", ondelete="CASCADE"),
        sa.UniqueConstraint("order_uid", name="uq_order_payments_order_uid"),
        sa.CheckConstraint("amount_cents > 0", name="ck_order_payments_amount"),
    )

    op.create_table(
        "saga_operations",
        sa.Column("saga_id", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("order_uid", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("reservation_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("kind", sa.String(length=24), nullable=False, server_default=sa.text("'ORDINARY_ORDER'")),
        sa.Column("buyer_uid", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("idempotency_key", sa.String(length=128), nullable=True),
        sa.Column("listing_uid", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("quantity", sa.Integer(), nullable=False),
        sa.Column("request_hash", sa.String(length=64), nullable=False),
        sa.Column("status", sa.String(length=24), nullable=False),
        sa.Column("step", sa.String(length=32), nullable=False),
        sa.Column("settlement_state", sa.String(length=24), nullable=False, server_default=sa.text("'NONE'")),
        sa.Column("failure_code", sa.String(length=48), nullable=True),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("next_retry_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_error", sa.String(length=64), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("order_uid", name="uq_saga_operations_order_uid"),
        sa.UniqueConstraint("reservation_id", name="uq_saga_operations_reservation_id"),
        sa.CheckConstraint("kind IN ('ORDINARY_ORDER', 'FLASH_ORDER')", name="ck_saga_kind"),
        sa.CheckConstraint("quantity > 0", name="ck_saga_quantity"),
        sa.CheckConstraint(
            "status IN ('IN_FLIGHT', 'ACTIVE_ORDER', 'FAILED', 'CANCELLED', 'COMPLETED', 'BLOCKED')",
            name="ck_saga_status",
        ),
        sa.CheckConstraint(
            "step IN ('RESERVING', 'CANCEL_REQUESTED', 'RESERVED', 'COMMITTING', "
            "'RELEASING', 'COMPENSATING', 'COMMITTED', 'RELEASED', 'FAILED')",
            name="ck_saga_step",
        ),
        sa.CheckConstraint(
            "settlement_state IN ('NONE', 'PENDING_COMMIT', 'COMMITTED', 'PENDING_RELEASE', 'RELEASED', 'BLOCKED')",
            name="ck_saga_settlement_state",
        ),
        sa.CheckConstraint("attempts >= 0", name="ck_saga_attempts"),
    )
    op.create_index(
        "uq_saga_buyer_idempotency_key",
        "saga_operations",
        ["buyer_uid", "idempotency_key"],
        unique=True,
        postgresql_where=sa.text("idempotency_key IS NOT NULL"),
    )
    op.create_index(
        "ix_saga_recovery_due",
        "saga_operations",
        ["next_retry_at", "saga_id"],
        postgresql_where=sa.text("status = 'IN_FLIGHT'"),
    )
    op.create_index(
        "ix_saga_settlement_pending",
        "saga_operations",
        ["updated_at", "saga_id"],
        postgresql_where=sa.text("settlement_state IN ('PENDING_COMMIT', 'PENDING_RELEASE')"),
    )
    op.create_index("ix_saga_buyer_created", "saga_operations", ["buyer_uid", "created_at", "order_uid"])

    op.create_table(
        "outbox_events",
        sa.Column("event_id", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("trace_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("channel", sa.String(length=16), nullable=False, server_default=sa.text("'RABBITMQ'")),
        sa.Column("routing_key", sa.String(length=120), nullable=True),
        sa.Column("event_type", sa.String(length=100), nullable=False),
        sa.Column("payload", postgresql.JSONB(), nullable=False),
        sa.Column("status", sa.String(length=15), nullable=False, server_default=sa.text("'PENDING'")),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("claim_token", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("available_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_error", sa.String(length=32), nullable=True),
        sa.CheckConstraint("channel IN ('LOCAL_CELERY', 'RABBITMQ')", name="ck_ord_outbox_channel"),
        sa.CheckConstraint(
            "status IN ('PENDING', 'DELIVERED', 'PUBLISHED', 'COMPLETED', 'FAILED')",
            name="ck_ord_outbox_status",
        ),
        sa.CheckConstraint("attempts >= 0", name="ck_ord_outbox_attempts"),
        sa.CheckConstraint("(status = 'COMPLETED') = (completed_at IS NOT NULL)", name="ck_ord_outbox_receipt"),
        sa.CheckConstraint("(status = 'PUBLISHED') = (published_at IS NOT NULL)", name="ck_ord_outbox_published"),
        sa.CheckConstraint(
            "status NOT IN ('FAILED', 'COMPLETED', 'PUBLISHED') OR claim_token IS NULL",
            name="ck_ord_outbox_claim",
        ),
    )
    op.create_index(
        "ix_ord_outbox_due",
        "outbox_events",
        ["available_at", "event_id"],
        postgresql_where=sa.text("status IN ('PENDING', 'DELIVERED')"),
    )

    op.create_table(
        "inbox_messages",
        sa.Column("consumer", sa.String(length=64), primary_key=True, nullable=False),
        sa.Column("message_id", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("message_type", sa.String(length=100), nullable=False),
        sa.Column("payload_hash", sa.String(length=64), nullable=False),
        sa.Column("received_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("processed_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
    )


def downgrade() -> None:
    op.drop_table("inbox_messages")
    op.drop_index("ix_ord_outbox_due", table_name="outbox_events")
    op.drop_table("outbox_events")
    op.drop_index("ix_saga_buyer_created", table_name="saga_operations")
    op.drop_index("ix_saga_settlement_pending", table_name="saga_operations")
    op.drop_index("ix_saga_recovery_due", table_name="saga_operations")
    op.drop_index("uq_saga_buyer_idempotency_key", table_name="saga_operations")
    op.drop_table("saga_operations")
    op.drop_table("order_payments")
    op.drop_index("ix_order_items_listing_uid", table_name="order_items")
    op.drop_table("order_items")
    op.drop_index("ix_orders_pending_expiry", table_name="orders")
    op.drop_index("ix_orders_buyer_created_uid", table_name="orders")
    op.drop_table("orders")
