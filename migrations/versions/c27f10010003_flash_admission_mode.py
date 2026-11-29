"""Keep the isolated PG control separate from Redis-backed activities."""

import sqlalchemy as sa
from alembic import op

revision = "c27f10010003"
down_revision = "b27f10010002"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("flash_activities", sa.Column("admission_mode", sa.String(8), nullable=False, server_default="REDIS"))
    op.create_check_constraint("ck_flash_admission_mode", "flash_activities", "admission_mode IN ('REDIS', 'PG_TEST')")


def downgrade():
    op.execute("""DO $$ BEGIN IF EXISTS (SELECT 1 FROM flash_activities WHERE admission_mode = 'PG_TEST') THEN
        RAISE EXCEPTION 'PG control activities exist; do not erase their admission mode';
        END IF; END $$""")
    op.drop_constraint("ck_flash_admission_mode", "flash_activities", type_="check")
    op.drop_column("flash_activities", "admission_mode")
