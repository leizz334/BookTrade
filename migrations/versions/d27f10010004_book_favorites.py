"""Persist unique per-user book favorites."""

import sqlalchemy as sa
from alembic import op

revision = "d27f10010004"
down_revision = "c27f10010003"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "book_favorites",
        sa.Column("user_uid", sa.Uuid(), sa.ForeignKey("users.uid", name="fk_favorites_user", ondelete="CASCADE"),
                  primary_key=True),
        sa.Column("book_uid", sa.Uuid(), sa.ForeignKey("books.uid", name="fk_favorites_book", ondelete="CASCADE"),
                  primary_key=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
    )
    op.create_index("ix_book_favorites_user_page", "book_favorites", ["user_uid", "created_at", "book_uid"])
    op.create_index("ix_book_favorites_book", "book_favorites", ["book_uid"])


def downgrade():
    op.execute("""DO $$ BEGIN IF EXISTS (SELECT 1 FROM book_favorites) THEN
        RAISE EXCEPTION 'Book favorites exist; refusing to discard them';
        END IF; END $$""")
    op.drop_table("book_favorites")
