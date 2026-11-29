"""Keep optional request correlation with each durable Outbox event."""
import sqlalchemy as sa
from alembic import op

revision = "e27f10010005"
down_revision = "d27f10010004"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("outbox_events", sa.Column("trace_id", sa.Uuid(), nullable=True))


def downgrade():
    op.drop_column("outbox_events", "trace_id")
