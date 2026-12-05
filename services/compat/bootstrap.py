"""Idempotent BT3 transition schema bootstrap for compat_db.

Runs ONLY against compat_db inside booktrade-bt3 Compose; never modifies
the untouched monolith migrations/ chain or .env.test database.
Drops legacy cross-service foreign keys as domains are extracted and creates
the minimal read projection tables (seller_projection, book_catalog_projection).
"""

from __future__ import annotations

import asyncio
import os

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

STATEMENTS = [
    # Drop cross-domain FKs to compat_db.users (Auth extracted in BT3-M1-T2).
    "ALTER TABLE books DROP CONSTRAINT IF EXISTS books_user_uid_fkey",
    "ALTER TABLE reviews DROP CONSTRAINT IF EXISTS reviews_user_uid_fkey",
    "ALTER TABLE book_favorites DROP CONSTRAINT IF EXISTS fk_favorites_user",
    "ALTER TABLE listings DROP CONSTRAINT IF EXISTS fk_listings_seller",
    "ALTER TABLE orders DROP CONSTRAINT IF EXISTS fk_orders_buyer",
    "ALTER TABLE flash_requests DROP CONSTRAINT IF EXISTS fk_flash_request_buyer",
    # Drop cross-domain FK to compat_db.books (Catalog extracted in BT3-M1-T3).
    "ALTER TABLE listings DROP CONSTRAINT IF EXISTS fk_listings_book",
    # Minimal seller_projection table (V2 Contract Section 1.3).
    """
    CREATE TABLE IF NOT EXISTS seller_projection (
        user_uid UUID PRIMARY KEY,
        username VARCHAR NOT NULL,
        is_verified BOOLEAN NOT NULL DEFAULT true,
        source_version BIGINT NOT NULL DEFAULT 1,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
    # Minimal book_catalog_projection table + deletion_barrier row-lock anchor (V2 Contract Sections 1.3 & 2).
    """
    CREATE TABLE IF NOT EXISTS book_catalog_projection (
        book_uid UUID PRIMARY KEY,
        title VARCHAR NOT NULL,
        author VARCHAR NOT NULL,
        isbn VARCHAR(32) NULL,
        publisher VARCHAR NOT NULL,
        published_date DATE NOT NULL,
        published_date_precision VARCHAR(8) NOT NULL DEFAULT 'day',
        page_count INTEGER NULL,
        language VARCHAR NOT NULL,
        description TEXT NULL,
        cover_url VARCHAR(512) NULL,
        owner_uid UUID NULL,
        source_version BIGINT NOT NULL DEFAULT 0,
        deletion_barrier BOOLEAN NOT NULL DEFAULT false,
        deleted_at TIMESTAMPTZ NULL,
        created_at TIMESTAMP NULL,
        update_at TIMESTAMP NULL,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
    "CREATE INDEX IF NOT EXISTS ix_book_proj_search_title ON book_catalog_projection (title)",
    "CREATE INDEX IF NOT EXISTS ix_book_proj_isbn ON book_catalog_projection (isbn) WHERE isbn IS NOT NULL",
]


async def run() -> None:
    db_url = os.environ["DATABASE_URL"]
    engine = create_async_engine(db_url, hide_parameters=True, pool_size=1, max_overflow=0)
    try:
        async with engine.begin() as conn:
            for stmt in STATEMENTS:
                await conn.execute(text(stmt))
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(run())
