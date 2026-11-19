"""Add available stock to seller listings."""

from alembic import op
import sqlalchemy as sa

revision = "d125cba00102"
down_revision = "d125cba00101"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("listings", sa.Column("stock", sa.Integer(), nullable=False, server_default="0"))
    op.create_check_constraint("ck_listings_stock_nonnegative", "listings", "stock >= 0")


def downgrade():
    op.drop_constraint("ck_listings_stock_nonnegative", "listings", type_="check")
    op.drop_column("listings", "stock")
