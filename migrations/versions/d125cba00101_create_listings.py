"""Create seller listings."""

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "d125cba00101"
down_revision = "c913a2f20104"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "listings",
        sa.Column("uid", postgresql.UUID(), primary_key=True),
        sa.Column("book_uid", postgresql.UUID(), nullable=False),
        sa.Column("seller_uid", postgresql.UUID(), nullable=False),
        sa.Column("price_cents", sa.Integer(), nullable=False),
        sa.Column("status", sa.String(), nullable=False, server_default="ACTIVE"),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("update_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.CheckConstraint("price_cents > 0", name="ck_listings_price_positive"),
        sa.CheckConstraint("status IN ('ACTIVE', 'INACTIVE')", name="ck_listings_status"),
        sa.ForeignKeyConstraint(["book_uid"], ["books.uid"], name="fk_listings_book", ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["seller_uid"], ["users.uid"], name="fk_listings_seller", ondelete="RESTRICT"),
    )
    op.create_index(
        "uq_listings_active_seller_book", "listings", ["seller_uid", "book_uid"], unique=True,
        postgresql_where=sa.text("status = 'ACTIVE'"),
    )
    op.create_index("ix_listings_seller_created_uid", "listings", ["seller_uid", "created_at", "uid"])
    op.create_index("ix_listings_book_uid", "listings", ["book_uid"])


def downgrade():
    op.drop_table("listings")
