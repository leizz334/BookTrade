"""Allocate flash inventory independently and journal flash request outcomes."""

import sqlalchemy as sa
from alembic import op

revision = "b27f10010002"
down_revision = "a27f10010001"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "flash_activities",
        sa.Column("uid", sa.Uuid(), primary_key=True),
        sa.Column("listing_uid", sa.Uuid(), sa.ForeignKey("listings.uid", name="fk_flash_listing", ondelete="RESTRICT"),
                  nullable=False),
        sa.Column("status", sa.String(12), nullable=False),
        *[sa.Column(name, sa.Integer(), nullable=False) for name in
          ("generation", "price_cents", "quota", "available", "reserved", "sold", "returned")],
        sa.Column("starts_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("ends_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint("status IN ('DRAFT','READY','ACTIVE','PAUSED','CLOSING','CLOSED')", name="ck_flash_status"),
        sa.CheckConstraint("starts_at < ends_at AND price_cents > 0 AND generation > 0", name="ck_flash_terms"),
        sa.CheckConstraint("quota > 0 AND available >= 0 AND reserved >= 0 AND sold >= 0 AND returned >= 0",
                           name="ck_flash_nonnegative"),
        sa.CheckConstraint("quota = CAST(available AS bigint) + reserved + sold + returned", name="ck_flash_balance"),
        sa.CheckConstraint("status <> 'CLOSED' OR available = 0", name="ck_flash_closed"),
    )
    op.create_index("ix_flash_listing_uid", "flash_activities", ["listing_uid"])
    op.add_column("listings", sa.Column("flash_stock", sa.Integer(), nullable=False, server_default="0"))
    op.create_check_constraint("ck_listings_flash_stock", "listings", "flash_stock >= 0")
    op.drop_constraint("ck_listings_stock_capacity", "listings", type_="check")
    op.create_check_constraint("ck_listings_stock_capacity", "listings",
                               "CAST(stock AS bigint) + reserved_stock + flash_stock <= 2147483647")
    op.add_column("orders", sa.Column("flash_activity_uid", sa.Uuid(), nullable=True))
    op.create_foreign_key("fk_orders_flash_activity", "orders", "flash_activities", ["flash_activity_uid"], ["uid"],
                          ondelete="RESTRICT")
    op.alter_column("orders", "idempotency_key", existing_type=sa.String(128), nullable=True)
    op.create_unique_constraint("uq_orders_flash_buyer", "orders", ["flash_activity_uid", "buyer_uid"])
    op.create_check_constraint("ck_orders_source", "orders", "(flash_activity_uid IS NULL) <> (idempotency_key IS NULL)")
    op.create_table(
        "flash_requests",
        sa.Column("uid", sa.Uuid(), primary_key=True),
        sa.Column("activity_uid", sa.Uuid(), nullable=False),
        sa.Column("buyer_uid", sa.Uuid(), nullable=False),
        sa.Column("generation", sa.Integer(), nullable=False),
        sa.Column("request_hash", sa.String(64), nullable=False),
        sa.Column("status", sa.String(12), nullable=False),
        sa.Column("order_uid", sa.Uuid()),
        sa.Column("failure_code", sa.String(32)),
        sa.ForeignKeyConstraint(["activity_uid"], ["flash_activities.uid"], name="fk_flash_request_activity", ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["buyer_uid"], ["users.uid"], name="fk_flash_request_buyer", ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["order_uid"], ["orders.uid"], name="fk_flash_request_order", ondelete="RESTRICT"),
        sa.UniqueConstraint("order_uid", name="uq_flash_request_order"),
        sa.CheckConstraint("generation > 0 AND status IN ('PROCESSING','SUCCEEDED','FAILED')", name="ck_flash_request"),
        sa.CheckConstraint("(status = 'SUCCEEDED') = (order_uid IS NOT NULL)", name="ck_flash_request_order"),
        sa.CheckConstraint("(status = 'FAILED') = (failure_code IS NOT NULL)", name="ck_flash_request_failure"),
    )
    op.create_index("ix_flash_requests_activity", "flash_requests", ["activity_uid", "generation", "uid"])
    op.create_index("ix_flash_requests_buyer", "flash_requests", ["buyer_uid"])


def downgrade():
    op.execute("""DO $$ BEGIN IF EXISTS (SELECT 1 FROM flash_activities) THEN
        RAISE EXCEPTION 'Flash sale history present; this migration cannot be safely downgraded';
        END IF; END $$""")
    op.drop_table("flash_requests")
    op.drop_constraint("ck_orders_source", "orders", type_="check")
    op.drop_constraint("uq_orders_flash_buyer", "orders", type_="unique")
    op.drop_constraint("fk_orders_flash_activity", "orders", type_="foreignkey")
    op.drop_column("orders", "flash_activity_uid")
    op.alter_column("orders", "idempotency_key", existing_type=sa.String(128), nullable=False)
    op.drop_constraint("ck_listings_stock_capacity", "listings", type_="check")
    op.drop_constraint("ck_listings_flash_stock", "listings", type_="check")
    op.drop_column("listings", "flash_stock")
    op.create_check_constraint("ck_listings_stock_capacity", "listings", "CAST(stock AS bigint) + reserved_stock <= 2147483647")
    op.drop_table("flash_activities")
