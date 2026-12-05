"""Catalog Service initial schema: books, tags, book_tags, reviews, book_favorites, outbox, inbox.

Revision ID: bt3_catalog_0001
Revises:
Create Date: 2026-12-05 14:32:00
"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql as pg

revision: str = "bt3_catalog_0001"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

TAG_NAME_WHITESPACE_SQL = (
    r"U&'\0009\000A\000B\000C\000D\0020\0085\00A0\1680\2000\2001\2002\2003\2004\2005\2006\2007\2008\2009\200A\2028\2029\202F\205F\3000'"
)


def upgrade() -> None:
    op.create_table(
        "books",
        sa.Column("uid", pg.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("title", sa.String(), nullable=False),
        sa.Column("author", sa.String(), nullable=False),
        sa.Column("publisher", sa.String(), nullable=False),
        sa.Column("published_date", sa.Date(), nullable=False),
        sa.Column("published_date_precision", sa.String(8), nullable=False, server_default=sa.text("'day'")),
        sa.Column("page_count", sa.Integer(), nullable=True),
        sa.Column("language", sa.String(), nullable=False),
        sa.Column("isbn", sa.String(32), nullable=True),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column("cover_url", sa.String(512), nullable=True),
        sa.Column("user_uid", pg.UUID(as_uuid=True), nullable=True),
        sa.Column("lifecycle_status", sa.String(12), nullable=False, server_default=sa.text("'ACTIVE'")),
        sa.Column("catalog_version", sa.BigInteger(), nullable=False, server_default=sa.text("1")),
        sa.Column("deleting_since", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", pg.TIMESTAMP(), nullable=False, server_default=sa.func.now()),
        sa.Column("update_at", pg.TIMESTAMP(), nullable=False, server_default=sa.func.now()),
        sa.CheckConstraint("published_date_precision IN ('day', 'month', 'year')", name="ck_books_published_date_precision"),
        sa.CheckConstraint("lifecycle_status IN ('ACTIVE', 'DELETING')", name="ck_books_lifecycle_status"),
        sa.CheckConstraint("catalog_version >= 1", name="ck_books_catalog_version"),
    )
    op.create_index("ix_books_catalog_order", "books", [sa.text("created_at DESC NULLS LAST"), sa.text("uid DESC")])
    op.create_index("uq_books_isbn_not_null", "books", ["isbn"], unique=True, postgresql_where=sa.text("isbn IS NOT NULL"))
    op.create_index(
        "ix_books_deleting",
        "books",
        ["deleting_since", "uid"],
        postgresql_where=sa.text("lifecycle_status = 'DELETING'"),
    )

    op.create_table(
        "tags",
        sa.Column("uid", pg.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("created_at", pg.TIMESTAMP(), nullable=False, server_default=sa.func.now()),
    )
    op.create_index(
        "uq_tags_name_normalized",
        "tags",
        [sa.text(f"lower(btrim(name, {TAG_NAME_WHITESPACE_SQL}))")],
        unique=True,
    )

    op.create_table(
        "book_tags",
        sa.Column("book_id", pg.UUID(as_uuid=True), sa.ForeignKey("books.uid", ondelete="CASCADE"), primary_key=True),
        sa.Column("tag_id", pg.UUID(as_uuid=True), sa.ForeignKey("tags.uid", ondelete="CASCADE"), primary_key=True),
    )

    op.create_table(
        "reviews",
        sa.Column("uid", pg.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("rating", sa.Integer(), nullable=False),
        sa.Column("review_text", sa.String(), nullable=False),
        sa.Column("user_uid", pg.UUID(as_uuid=True), nullable=True),
        sa.Column("book_uid", pg.UUID(as_uuid=True), sa.ForeignKey("books.uid", ondelete="CASCADE"), nullable=True),
        sa.Column("created_at", pg.TIMESTAMP(), nullable=False, server_default=sa.func.now()),
        sa.Column("update_at", pg.TIMESTAMP(), nullable=False, server_default=sa.func.now()),
        sa.CheckConstraint("rating >= 1 AND rating <= 5", name="ck_reviews_rating"),
    )
    op.create_index("ix_reviews_user_uid", "reviews", ["user_uid"])
    op.create_index("ix_reviews_book_uid", "reviews", ["book_uid"])

    op.create_table(
        "book_favorites",
        sa.Column("user_uid", pg.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column(
            "book_uid",
            pg.UUID(as_uuid=True),
            sa.ForeignKey("books.uid", ondelete="CASCADE", name="fk_favorites_book"),
            primary_key=True,
            nullable=False,
        ),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
    )
    op.create_index("ix_book_favorites_user_page", "book_favorites", ["user_uid", "created_at", "book_uid"])
    op.create_index("ix_book_favorites_book", "book_favorites", ["book_uid"])

    op.create_table(
        "outbox_events",
        sa.Column("event_id", pg.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("trace_id", pg.UUID(as_uuid=True), nullable=True),
        sa.Column("channel", sa.String(16), nullable=False, server_default=sa.text("'LOCAL_CELERY'")),
        sa.Column("routing_key", sa.String(120), nullable=True),
        sa.Column("event_type", sa.String(100), nullable=False),
        sa.Column("payload", pg.JSONB(), nullable=False),
        sa.Column("status", sa.String(15), nullable=False, server_default=sa.text("'PENDING'")),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("claim_token", pg.UUID(as_uuid=True), nullable=True),
        sa.Column("available_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_error", sa.String(32), nullable=True),
        sa.CheckConstraint("channel IN ('LOCAL_CELERY', 'RABBITMQ')", name="ck_catalog_outbox_channel"),
        sa.CheckConstraint(
            "status IN ('PENDING', 'DELIVERED', 'PUBLISHED', 'COMPLETED', 'FAILED')",
            name="ck_catalog_outbox_status",
        ),
        sa.CheckConstraint("attempts >= 0", name="ck_catalog_outbox_attempts"),
        sa.CheckConstraint("(status = 'COMPLETED') = (completed_at IS NOT NULL)", name="ck_catalog_outbox_receipt"),
        sa.CheckConstraint("(status = 'PUBLISHED') = (published_at IS NOT NULL)", name="ck_catalog_outbox_published"),
        sa.CheckConstraint(
            "status NOT IN ('FAILED', 'COMPLETED', 'PUBLISHED') OR claim_token IS NULL",
            name="ck_catalog_outbox_claim",
        ),
    )
    op.create_index(
        "ix_catalog_outbox_due",
        "outbox_events",
        ["available_at", "event_id"],
        postgresql_where=sa.text("status IN ('PENDING', 'DELIVERED')"),
    )

    op.create_table(
        "inbox_messages",
        sa.Column("consumer", sa.String(64), primary_key=True, nullable=False),
        sa.Column("message_id", pg.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("message_type", sa.String(100), nullable=False),
        sa.Column("payload_hash", sa.String(64), nullable=False),
        sa.Column("received_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("processed_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
    )


def downgrade() -> None:
    op.drop_table("inbox_messages")
    op.drop_index("ix_catalog_outbox_due", table_name="outbox_events")
    op.drop_table("outbox_events")
    op.drop_index("ix_book_favorites_book", table_name="book_favorites")
    op.drop_index("ix_book_favorites_user_page", table_name="book_favorites")
    op.drop_table("book_favorites")
    op.drop_index("ix_reviews_book_uid", table_name="reviews")
    op.drop_index("ix_reviews_user_uid", table_name="reviews")
    op.drop_table("reviews")
    op.drop_table("book_tags")
    op.drop_index("uq_tags_name_normalized", table_name="tags")
    op.drop_table("tags")
    op.drop_index("ix_books_deleting", table_name="books")
    op.drop_index("uq_books_isbn_not_null", table_name="books")
    op.drop_index("ix_books_catalog_order", table_name="books")
    op.drop_table("books")
