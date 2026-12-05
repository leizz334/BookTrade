"""Initial inventory_db schema: projections, listings, flash sales, reservation ledger, outbox & inbox.

Revision ID: bt3_inventory_0001
Revises:
Create Date: 2026-12-06
"""

from collections.abc import Sequence

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision: str = "bt3_inventory_0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "book_catalog_projection",
        sa.Column("book_uid", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("title", sa.String(), nullable=False),
        sa.Column("author", sa.String(), nullable=False),
        sa.Column("isbn", sa.String(length=32), nullable=True),
        sa.Column("publisher", sa.String(), nullable=False),
        sa.Column("published_date", sa.Date(), nullable=False),
        sa.Column("published_date_precision", sa.String(length=8), nullable=False, server_default=sa.text("'day'")),
        sa.Column("page_count", sa.Integer(), nullable=True),
        sa.Column("language", sa.String(), nullable=False),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column("cover_url", sa.String(length=512), nullable=True),
        sa.Column("owner_uid", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("source_version", sa.BigInteger(), nullable=False, server_default=sa.text("0")),
        sa.Column("deletion_barrier", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("deleted_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", postgresql.TIMESTAMP(), nullable=True),
        sa.Column("update_at", postgresql.TIMESTAMP(), nullable=True),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.CheckConstraint("published_date_precision IN ('day', 'month', 'year')", name="ck_inv_book_proj_precision"),
        sa.CheckConstraint("source_version >= 0", name="ck_inv_book_proj_source_version"),
    )
    op.create_index("ix_inv_book_proj_isbn", "book_catalog_projection", ["isbn"])
    op.create_index("ix_inv_book_proj_title", "book_catalog_projection", ["title"])

    op.create_table(
        "seller_projection",
        sa.Column("user_uid", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("username", sa.String(), nullable=False),
        sa.Column("is_verified", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column("source_version", sa.BigInteger(), nullable=False, server_default=sa.text("0")),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.CheckConstraint("source_version >= 0", name="ck_inv_seller_proj_source_version"),
    )

    op.create_table(
        "listings",
        sa.Column("uid", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("book_uid", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("seller_uid", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("price_cents", sa.Integer(), nullable=False),
        sa.Column("condition", sa.String(length=32), nullable=True),
        sa.Column("stock", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("reserved_stock", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("flash_stock", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("status", sa.String(), nullable=False, server_default=sa.text("'ACTIVE'")),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("update_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.CheckConstraint("price_cents > 0", name="ck_listings_price_positive"),
        sa.CheckConstraint("stock >= 0", name="ck_listings_stock_nonnegative"),
        sa.CheckConstraint("reserved_stock >= 0", name="ck_listings_reserved_stock_nonnegative"),
        sa.CheckConstraint("flash_stock >= 0", name="ck_listings_flash_stock"),
        sa.CheckConstraint(
            "CAST(stock AS bigint) + reserved_stock + flash_stock <= 2147483647",
            name="ck_listings_stock_capacity",
        ),
        sa.CheckConstraint("status IN ('ACTIVE', 'INACTIVE')", name="ck_listings_status"),
    )
    op.create_index(
        "uq_listings_active_seller_book",
        "listings",
        ["seller_uid", "book_uid"],
        unique=True,
        postgresql_where=sa.text("status = 'ACTIVE'"),
    )
    op.create_index("ix_listings_seller_created_uid", "listings", ["seller_uid", "created_at", "uid"])
    op.create_index("ix_listings_book_uid", "listings", ["book_uid"])

    op.create_table(
        "flash_activities",
        sa.Column("uid", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("listing_uid", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("status", sa.String(length=12), nullable=False),
        sa.Column("generation", sa.Integer(), nullable=False, server_default=sa.text("1")),
        sa.Column("admission_mode", sa.String(length=8), nullable=False, server_default=sa.text("'REDIS'")),
        sa.Column("price_cents", sa.Integer(), nullable=False),
        sa.Column("quota", sa.Integer(), nullable=False),
        sa.Column("available", sa.Integer(), nullable=False),
        sa.Column("reserved", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("sold", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("returned", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("starts_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("ends_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["listing_uid"], ["listings.uid"], name="fk_flash_listing", ondelete="RESTRICT"),
        sa.CheckConstraint("status IN ('DRAFT','READY','ACTIVE','PAUSED','CLOSING','CLOSED')", name="ck_flash_status"),
        sa.CheckConstraint("starts_at < ends_at AND price_cents > 0 AND generation > 0", name="ck_flash_terms"),
        sa.CheckConstraint(
            "quota > 0 AND available >= 0 AND reserved >= 0 AND sold >= 0 AND returned >= 0",
            name="ck_flash_nonnegative",
        ),
        sa.CheckConstraint("quota = CAST(available AS bigint) + reserved + sold + returned", name="ck_flash_balance"),
        sa.CheckConstraint("status <> 'CLOSED' OR available = 0", name="ck_flash_closed"),
        sa.CheckConstraint("admission_mode IN ('REDIS', 'PG_TEST')", name="ck_flash_admission_mode"),
    )
    op.create_index("ix_flash_listing_uid", "flash_activities", ["listing_uid"])

    op.create_table(
        "flash_requests",
        sa.Column("uid", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("activity_uid", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("buyer_uid", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("generation", sa.Integer(), nullable=False),
        sa.Column("request_hash", sa.String(length=64), nullable=False),
        sa.Column("status", sa.String(length=12), nullable=False),
        sa.Column("order_uid", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("failure_code", sa.String(length=32), nullable=True),
        sa.ForeignKeyConstraint(
            ["activity_uid"], ["flash_activities.uid"], name="fk_flash_request_activity", ondelete="RESTRICT"
        ),
        sa.UniqueConstraint("order_uid", name="uq_flash_request_order"),
        sa.CheckConstraint("generation > 0 AND status IN ('PROCESSING','SUCCEEDED','FAILED')", name="ck_flash_request"),
        sa.CheckConstraint("(status = 'SUCCEEDED') = (order_uid IS NOT NULL)", name="ck_flash_request_order"),
        sa.CheckConstraint("(status = 'FAILED') = (failure_code IS NOT NULL)", name="ck_flash_request_failure"),
    )
    op.create_index("ix_flash_requests_activity", "flash_requests", ["activity_uid", "generation", "uid"])
    op.create_index("ix_flash_requests_buyer", "flash_requests", ["buyer_uid"])

    op.create_table(
        "inventory_reservations",
        sa.Column("reservation_id", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("order_uid", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("buyer_uid", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("listing_uid", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("activity_uid", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("generation", sa.Integer(), nullable=True),
        sa.Column("quantity", sa.Integer(), nullable=False),
        sa.Column("unit_price_cents", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("book_uid", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("seller_uid", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("book_title", sa.String(), nullable=False, server_default=sa.text("''")),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column("cancel_tombstone", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("failure_code", sa.String(length=48), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("settled_at", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(
            ["activity_uid"], ["flash_activities.uid"], name="fk_inv_res_activity", ondelete="RESTRICT"
        ),
        sa.UniqueConstraint("order_uid", name="uq_inv_reservations_order_uid"),
        sa.CheckConstraint("quantity > 0", name="ck_inv_res_quantity"),
        sa.CheckConstraint(
            "status IN ('RESERVED', 'COMMITTED', 'RELEASED', 'REJECTED')",
            name="ck_inv_res_status",
        ),
        sa.CheckConstraint(
            "(status IN ('RESERVED', 'COMMITTED') AND unit_price_cents > 0) "
            "OR (status IN ('RELEASED', 'REJECTED') AND unit_price_cents >= 0)",
            name="ck_inv_res_price",
        ),
        sa.CheckConstraint(
            "(status = 'REJECTED') = (failure_code IS NOT NULL)",
            name="ck_inv_res_failure_code",
        ),
    )
    op.create_index("ix_inv_res_listing_status", "inventory_reservations", ["listing_uid", "status"])
    op.create_index("ix_inv_res_activity_status", "inventory_reservations", ["activity_uid", "status"])
    op.create_index(
        "ix_inv_res_reserved_created",
        "inventory_reservations",
        ["created_at", "reservation_id"],
        postgresql_where=sa.text("status = 'RESERVED'"),
    )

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
        sa.CheckConstraint("channel IN ('LOCAL_CELERY', 'RABBITMQ')", name="ck_inv_outbox_channel"),
        sa.CheckConstraint(
            "status IN ('PENDING', 'DELIVERED', 'PUBLISHED', 'COMPLETED', 'FAILED')",
            name="ck_inv_outbox_status",
        ),
        sa.CheckConstraint("attempts >= 0", name="ck_inv_outbox_attempts"),
        sa.CheckConstraint("(status = 'COMPLETED') = (completed_at IS NOT NULL)", name="ck_inv_outbox_receipt"),
        sa.CheckConstraint("(status = 'PUBLISHED') = (published_at IS NOT NULL)", name="ck_inv_outbox_published"),
        sa.CheckConstraint(
            "status NOT IN ('FAILED', 'COMPLETED', 'PUBLISHED') OR claim_token IS NULL",
            name="ck_inv_outbox_claim",
        ),
    )
    op.create_index(
        "ix_inv_outbox_due",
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
    op.drop_index("ix_inv_outbox_due", table_name="outbox_events")
    op.drop_table("outbox_events")
    op.drop_index("ix_inv_res_reserved_created", table_name="inventory_reservations")
    op.drop_index("ix_inv_res_activity_status", table_name="inventory_reservations")
    op.drop_index("ix_inv_res_listing_status", table_name="inventory_reservations")
    op.drop_table("inventory_reservations")
    op.drop_index("ix_flash_requests_buyer", table_name="flash_requests")
    op.drop_index("ix_flash_requests_activity", table_name="flash_requests")
    op.drop_table("flash_requests")
    op.drop_index("ix_flash_listing_uid", table_name="flash_activities")
    op.drop_table("flash_activities")
    op.drop_index("ix_listings_book_uid", table_name="listings")
    op.drop_index("ix_listings_seller_created_uid", table_name="listings")
    op.drop_index("uq_listings_active_seller_book", table_name="listings")
    op.drop_table("listings")
    op.drop_table("seller_projection")
    op.drop_index("ix_inv_book_proj_title", table_name="book_catalog_projection")
    op.drop_index("ix_inv_book_proj_isbn", table_name="book_catalog_projection")
    op.drop_table("book_catalog_projection")
