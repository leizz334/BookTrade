"""Persist Outbox delivery state and completion receipts."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql as pg

revision = "a27f10010001"
down_revision = "f410ae010001"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "outbox_events",
        sa.Column("event_id", pg.UUID(), primary_key=True),
        sa.Column("event_type", sa.String(100), nullable=False),
        sa.Column("payload", pg.JSONB(), nullable=False),
        sa.Column("status", sa.String(15), nullable=False, server_default="PENDING"),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("claim_token", pg.UUID()),
        sa.Column("available_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("completed_at", sa.DateTime(timezone=True)),
        sa.Column("last_error", sa.String(32)),
        sa.CheckConstraint("status IN ('PENDING', 'DELIVERED', 'COMPLETED', 'FAILED')", name="ck_outbox_status"),
        sa.CheckConstraint("attempts >= 0", name="ck_outbox_attempts"),
        sa.CheckConstraint("(status = 'COMPLETED') = (completed_at IS NOT NULL)", name="ck_outbox_receipt"),
        sa.CheckConstraint("status NOT IN ('FAILED', 'COMPLETED') OR claim_token IS NULL", name="ck_outbox_claim"),
    )
    op.create_index(
        "ix_outbox_due", "outbox_events", ["available_at", "event_id"],
        postgresql_where=sa.text("status IN ('PENDING', 'DELIVERED')"),
    )


def downgrade():
    op.drop_table("outbox_events")
