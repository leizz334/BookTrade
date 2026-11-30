"""Add optional book ISBN/description/cover_url and listing condition columns."""

import sqlalchemy as sa
from alembic import op

revision = "f520a0010006"
down_revision = "e27f10010005"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("books", sa.Column("isbn", sa.String(length=32), nullable=True))
    op.add_column("books", sa.Column("description", sa.Text(), nullable=True))
    op.add_column("books", sa.Column("cover_url", sa.String(length=512), nullable=True))
    op.create_index(
        "uq_books_isbn_not_null",
        "books",
        ["isbn"],
        unique=True,
        postgresql_where=sa.text("isbn IS NOT NULL"),
    )
    op.add_column("listings", sa.Column("condition", sa.String(length=32), nullable=True))


def downgrade():
    op.drop_column("listings", "condition")
    op.drop_index("uq_books_isbn_not_null", table_name="books")
    op.drop_column("books", "cover_url")
    op.drop_column("books", "description")
    op.drop_column("books", "isbn")
