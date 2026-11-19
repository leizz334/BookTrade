"""Enforce case-insensitive tag names and cascade tag link cleanup."""

from alembic import op
import sqlalchemy as sa

revision = "c913a2f20104"
down_revision = "c913a2f20101"
branch_labels = None
depends_on = None

NORMALIZED_NAME = r"lower(btrim(name, U&'\0009\000A\000B\000C\000D\0020\0085\00A0\1680\2000\2001\2002\2003\2004\2005\2006\2007\2008\2009\200A\2028\2029\202F\205F\3000'))"


def replace_tag_foreign_key(ondelete=None):
    name = "booktag_tag_id_fkey"
    op.drop_constraint(name, "booktag", type_="foreignkey")
    op.create_foreign_key(name, "booktag", "tags", ["tag_id"], ["uid"], ondelete=ondelete)


def upgrade():
    op.execute(f"""
        DO $community$
        BEGIN
            IF EXISTS (
                SELECT 1 FROM tags GROUP BY {NORMALIZED_NAME} HAVING count(*) > 1
            ) THEN
                RAISE EXCEPTION 'Resolve duplicate normalized tag names before upgrading';
            END IF;
        END;
        $community$
    """)
    op.create_index("uq_tags_name_normalized", "tags", [sa.text(NORMALIZED_NAME)], unique=True)
    replace_tag_foreign_key("CASCADE")


def downgrade():
    replace_tag_foreign_key()
    op.drop_index("uq_tags_name_normalized", table_name="tags")
