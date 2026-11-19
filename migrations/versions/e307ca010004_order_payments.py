"""Record unique simulated payments."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "e307ca010004"
down_revision = "e307ca010001"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "order_payments",
        sa.Column("txn_id", sa.String(128), primary_key=True),
        sa.Column("order_uid", postgresql.UUID(), nullable=False),
        sa.Column("amount_cents", sa.BigInteger(), nullable=False),
        sa.Column("paid_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["order_uid"], ["orders.uid"], name="fk_order_payments_order", ondelete="CASCADE"),
        sa.UniqueConstraint("order_uid", name="uq_order_payments_order_uid"),
        sa.CheckConstraint("amount_cents > 0", name="ck_order_payments_amount"),
    )


def downgrade():
    op.execute("LOCK TABLE order_payments IN ACCESS EXCLUSIVE MODE")
    op.execute("""
        DO $payment$
        BEGIN
            IF EXISTS (SELECT 1 FROM order_payments) THEN
                RAISE EXCEPTION 'Cannot downgrade with simulated payment history';
            END IF;
        END;
        $payment$
    """)
    op.drop_table("order_payments")
