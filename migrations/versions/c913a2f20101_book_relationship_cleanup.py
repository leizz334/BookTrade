"""Cascade book deletion to reviews and association rows."""

from alembic import op

revision = "c913a2f20101"
down_revision = "b734db4c1e01"
branch_labels = None
depends_on = None


def replace_book_foreign_keys(ondelete=None):
    for table, column in (("reviews", "book_uid"), ("booktag", "book_id")):
        name = f"{table}_{column}_fkey"
        op.drop_constraint(name, table, type_="foreignkey")
        op.create_foreign_key(name, table, "books", [column], ["uid"], ondelete=ondelete)


def upgrade():
    replace_book_foreign_keys("CASCADE")


def downgrade():
    replace_book_foreign_keys()
