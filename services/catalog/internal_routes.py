"""Internal service-to-service routes for Catalog Service (/internal/v1/catalog/*)."""

from __future__ import annotations

from uuid import UUID

from fastapi import APIRouter, Depends, Query
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import lazyload

from bt_common.errors import BookNotFound
from bt_common.internal_auth import require_internal_service

from .config import get_settings
from .db import get_session
from .models import BookLifecycleStatus, CatalogBook, CatalogReview
from .schemas import Book, InternalBookSnapshot, ReviewModel

internal_catalog_router = APIRouter(prefix="/internal/v1/catalog", include_in_schema=False)
ALLOWED_CALLERS = {"auth", "compat", "trade", "inventory", "order", "catalog"}


@internal_catalog_router.get("/users/{user_uid}/contributions")
async def get_user_contributions(
    user_uid: UUID,
    _caller: str = require_internal_service(
        lambda: get_settings().INTERNAL_SERVICE_SECRET,
        allowed_services={"auth", "catalog"},
    ),
    session: AsyncSession = Depends(get_session),
):
    """Stable contract consumed by Auth GET /api/v1/auth/me."""
    books = (
        await session.execute(
            select(CatalogBook)
            .where(
                CatalogBook.user_uid == user_uid,
                CatalogBook.lifecycle_status == BookLifecycleStatus.ACTIVE,
            )
            .options(lazyload(CatalogBook.reviews), lazyload(CatalogBook.tags))
            .order_by(CatalogBook.created_at.desc().nulls_last(), CatalogBook.uid.desc())
        )
    ).scalars().all()
    reviews = (
        await session.execute(
            select(CatalogReview)
            .where(CatalogReview.user_uid == user_uid)
            .order_by(CatalogReview.created_at.desc().nulls_last(), CatalogReview.uid.desc())
        )
    ).scalars().all()
    return {
        "books": [Book.model_validate(b).model_dump(mode="json") for b in books],
        "reviews": [ReviewModel.model_validate(r).model_dump(mode="json") for r in reviews],
    }


@internal_catalog_router.get("/books")
async def list_book_snapshots(
    after_uid: UUID | None = None,
    limit: int = Query(default=200, ge=1, le=500),
    _caller: str = require_internal_service(
        lambda: get_settings().INTERNAL_SERVICE_SECRET,
        allowed_services=ALLOWED_CALLERS,
    ),
    session: AsyncSession = Depends(get_session),
):
    """Cursor-paginated authoritative book snapshot for book_catalog_projection rebuild & reconciliation."""
    stmt = (
        select(CatalogBook)
        .options(lazyload(CatalogBook.reviews), lazyload(CatalogBook.tags))
        .where(CatalogBook.lifecycle_status == BookLifecycleStatus.ACTIVE)
        .order_by(CatalogBook.uid.asc())
        .limit(limit + 1)
    )
    if after_uid is not None:
        stmt = stmt.where(CatalogBook.uid > after_uid)
    rows = (await session.execute(stmt)).scalars().all()
    has_next = len(rows) > limit
    page = rows[:limit]
    return {
        "items": [InternalBookSnapshot.model_validate(b).model_dump(mode="json") for b in page],
        "next_after_uid": str(page[-1].uid) if has_next and page else None,
    }


@internal_catalog_router.get("/books/{book_uid}", response_model=InternalBookSnapshot)
async def get_book_snapshot(
    book_uid: UUID,
    _caller: str = require_internal_service(
        lambda: get_settings().INTERNAL_SERVICE_SECRET,
        allowed_services=ALLOWED_CALLERS,
    ),
    session: AsyncSession = Depends(get_session),
):
    """Authoritative read fallback for Trade/Inventory projection pull-on-miss."""
    book = await session.get(CatalogBook, book_uid)
    if book is None or book.lifecycle_status != BookLifecycleStatus.ACTIVE:
        raise BookNotFound()
    return InternalBookSnapshot.model_validate(book)
