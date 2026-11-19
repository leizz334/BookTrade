"""Index the public catalog's stable default sort."""

from alembic import op
from sqlalchemy import text

revision = "f410ae010001"
down_revision = "e307ca010005"
branch_labels = None
depends_on = None


def upgrade():
    op.create_index(
        "ix_books_catalog_order", "books",
        [text("created_at DESC NULLS LAST"), text("uid DESC")],
    )


def downgrade():
    op.drop_index("ix_books_catalog_order", table_name="books")
