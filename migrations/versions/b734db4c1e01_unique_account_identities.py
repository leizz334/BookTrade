"""Enforce normalized identities without rewriting existing accounts."""

from alembic import op
import sqlalchemy as sa


revision = "b734db4c1e01"
down_revision = "a04d79012711"
branch_labels = None
depends_on = None


def upgrade():
    for field in ("email", "username"):
        identity = f"lower(btrim({field}))"
        op.execute(f"""
            DO $booktrade_auth$
            BEGIN
                IF EXISTS (SELECT 1 FROM users GROUP BY {identity} HAVING count(*) > 1) THEN
                    RAISE EXCEPTION 'Resolve duplicate normalized users.{field} before upgrading';
                END IF;
            END;
            $booktrade_auth$
        """)
        op.create_index(
            f"uq_users_{field}_normalized", "users", [sa.text(identity)], unique=True
        )


def downgrade():
    op.drop_index("uq_users_username_normalized", table_name="users")
    op.drop_index("uq_users_email_normalized", table_name="users")
