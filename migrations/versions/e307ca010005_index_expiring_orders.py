"""Index pending orders by expiry."""

import sqlalchemy as sa
from alembic import op

revision = "e307ca010005"
down_revision = "e307ca010004"
branch_labels = None
depends_on = None


def upgrade():
    op.create_index(
        "ix_orders_pending_expiry", "orders", ["expires_at", "uid"],
        postgresql_where=sa.text("status = 'PENDING_PAYMENT'"),
    )


def downgrade():
    op.drop_index("ix_orders_pending_expiry", table_name="orders")
