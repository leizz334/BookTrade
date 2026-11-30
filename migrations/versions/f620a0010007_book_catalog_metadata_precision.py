"""Record publication-date precision and allow unknown edition page counts."""

import sqlalchemy as sa
from alembic import op

revision = "f620a0010007"
down_revision = "f520a0010006"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "books",
        sa.Column("published_date_precision", sa.String(length=8), nullable=False, server_default=sa.text("'day'")),
    )
    op.create_check_constraint(
        "ck_books_published_date_precision",
        "books",
        "published_date_precision IN ('day', 'month', 'year')",
    )
    op.alter_column("books", "page_count", existing_type=sa.Integer(), nullable=True)


def downgrade():
    op.alter_column("books", "page_count", existing_type=sa.Integer(), nullable=False)
    op.drop_constraint("ck_books_published_date_precision", "books", type_="check")
    op.drop_column("books", "published_date_precision")
