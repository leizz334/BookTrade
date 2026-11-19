"""Create orders, immutable item snapshots and listing reservations."""

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "e307ca010001"
down_revision = "d125cba00102"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("listings", sa.Column("reserved_stock", sa.Integer(), nullable=False, server_default="0"))
    op.create_check_constraint("ck_listings_reserved_stock_nonnegative", "listings", "reserved_stock >= 0")
    op.create_check_constraint(
        "ck_listings_stock_capacity", "listings", "CAST(stock AS bigint) + reserved_stock <= 2147483647",
    )
    op.create_table(
        "orders",
        sa.Column("uid", postgresql.UUID(), primary_key=True),
        sa.Column("buyer_uid", postgresql.UUID(), nullable=False),
        sa.Column("idempotency_key", sa.String(128), nullable=False),
        sa.Column("request_hash", sa.String(64), nullable=False),
        sa.Column("status", sa.String(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("update_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["buyer_uid"], ["users.uid"], name="fk_orders_buyer", ondelete="RESTRICT"),
        sa.UniqueConstraint("buyer_uid", "idempotency_key", name="uq_orders_buyer_idempotency_key"),
        sa.CheckConstraint("status IN ('PENDING_PAYMENT', 'PAID', 'CANCELLED')", name="ck_orders_status"),
        sa.CheckConstraint("expires_at > created_at", name="ck_orders_expiry"),
    )
    op.create_index("ix_orders_buyer_created_uid", "orders", ["buyer_uid", "created_at", "uid"])
    op.create_table(
        "order_items",
        sa.Column("order_uid", postgresql.UUID(), primary_key=True),
        sa.Column("listing_uid", postgresql.UUID(), nullable=False),
        sa.Column("book_uid", postgresql.UUID(), nullable=False),
        sa.Column("seller_uid", postgresql.UUID(), nullable=False),
        sa.Column("book_title", sa.String(), nullable=False),
        sa.Column("unit_price_cents", sa.Integer(), nullable=False),
        sa.Column("quantity", sa.Integer(), nullable=False),
        sa.Column("total_cents", sa.BigInteger(), nullable=False),
        sa.ForeignKeyConstraint(["order_uid"], ["orders.uid"], name="fk_order_items_order", ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["listing_uid"], ["listings.uid"], name="fk_order_items_listing", ondelete="RESTRICT"),
        sa.CheckConstraint("quantity > 0", name="ck_order_items_quantity"),
        sa.CheckConstraint("unit_price_cents > 0", name="ck_order_items_price"),
        sa.CheckConstraint("total_cents = CAST(unit_price_cents AS bigint) * quantity", name="ck_order_items_total"),
    )
    op.create_index("ix_order_items_listing_uid", "order_items", ["listing_uid"])


def downgrade():
    # Block new reservations before checking that the order tables can be removed safely.
    op.execute("LOCK TABLE orders, listings, order_items IN ACCESS EXCLUSIVE MODE")
    op.execute("""
        DO $orders$
        BEGIN
            IF EXISTS (SELECT 1 FROM orders) OR EXISTS (SELECT 1 FROM listings WHERE reserved_stock <> 0) THEN
                RAISE EXCEPTION 'Cannot downgrade order schema with order history or reserved inventory';
            END IF;
        END;
        $orders$
    """)
    op.drop_table("order_items")
    op.drop_table("orders")
    op.drop_constraint("ck_listings_stock_capacity", "listings", type_="check")
    op.drop_constraint("ck_listings_reserved_stock_nonnegative", "listings", type_="check")
    op.drop_column("listings", "reserved_stock")
