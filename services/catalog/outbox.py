"""Transactional local Outbox for Catalog cache invalidation retries."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from uuid import UUID, uuid4

from sqlalchemy import func, literal_column, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from bt_common.messaging import ROUTING_BOOK_DELETED, ROUTING_BOOK_UPSERTED, enqueue_rabbitmq_event
from bt_common.telemetry import trace_id_var

from .cache import INVALIDATION_BATCH, BookDetailCache, cache_redis, get_book_detail_cache
from .config import get_settings
from .models import CatalogBook, CatalogOutboxEvent

INVALIDATE_DETAIL = "books.detail.invalidate"
BOOK_UPSERTED = ROUTING_BOOK_UPSERTED
BOOK_DELETED = ROUTING_BOOK_DELETED
OPEN = ("PENDING", "DELIVERED")
OPEN_SQL = tuple(literal_column(f"'{state}'") for state in OPEN)
CLAIM_LEASE = timedelta(seconds=30)
MAX_ATTEMPTS = 8


def queue_invalidation(session: AsyncSession, *book_uids: UUID | None) -> None:
    prefix = get_book_detail_cache().prefix
    ids = list(dict.fromkeys(str(uid) for uid in book_uids if uid is not None))
    for offset in range(0, len(ids), INVALIDATION_BATCH):
        session.add(
            CatalogOutboxEvent(
                channel="LOCAL_CELERY",
                event_type=INVALIDATE_DETAIL,
                payload={"book_uids": ids[offset : offset + INVALIDATION_BATCH], "cache_prefix": prefix},
                trace_id=trace_id_var.get(),
            )
        )


def queue_book_upserted(session: AsyncSession, book: CatalogBook) -> UUID:
    return enqueue_rabbitmq_event(
        session,
        CatalogOutboxEvent,
        routing_key=ROUTING_BOOK_UPSERTED,
        event_type=BOOK_UPSERTED,
        producer="catalog",
        aggregate_id=book.uid,
        aggregate_version=int(book.catalog_version),
        payload={
            "book_uid": str(book.uid),
            "title": book.title,
            "author": book.author,
            "isbn": book.isbn,
            "publisher": book.publisher,
            "published_date": book.published_date.isoformat(),
            "published_date_precision": book.published_date_precision,
            "page_count": book.page_count,
            "language": book.language,
            "description": book.description,
            "cover_url": book.cover_url,
            "owner_uid": str(book.user_uid) if book.user_uid else None,
            "source_version": int(book.catalog_version),
            "created_at": book.created_at.isoformat() if book.created_at else None,
            "update_at": book.update_at.isoformat() if book.update_at else None,
        },
    )


def queue_book_deleted(session: AsyncSession, book_uid: UUID, catalog_version: int) -> UUID:
    return enqueue_rabbitmq_event(
        session,
        CatalogOutboxEvent,
        routing_key=ROUTING_BOOK_DELETED,
        event_type=BOOK_DELETED,
        producer="catalog",
        aggregate_id=book_uid,
        aggregate_version=int(catalog_version),
        payload={
            "book_uid": str(book_uid),
            "source_version": int(catalog_version),
        },
    )


async def process_one_invalidation(sessions: async_sessionmaker[AsyncSession]) -> bool:
    """Claim one due local invalidation event with SKIP LOCKED, execute DEL, and record receipt."""
    async with sessions.begin() as session:
        due = (
            select(CatalogOutboxEvent)
            .where(
                CatalogOutboxEvent.channel == literal_column("'LOCAL_CELERY'"),
                CatalogOutboxEvent.event_type == INVALIDATE_DETAIL,
                CatalogOutboxEvent.status.in_(OPEN_SQL),
                CatalogOutboxEvent.available_at <= func.statement_timestamp(),
            )
            .order_by(CatalogOutboxEvent.available_at, CatalogOutboxEvent.event_id)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        event = (await session.execute(due)).scalar_one_or_none()
        if event is None:
            return False
        if event.attempts >= MAX_ATTEMPTS:
            event.status = "FAILED"
            event.claim_token = None
            event.last_error = event.last_error or "attempts_exhausted"
            return True
        fence_token = uuid4()
        event_id = event.event_id
        payload = dict(event.payload)
        event.claim_token = fence_token
        event.attempts += 1
        event.status = "DELIVERED"
        event.available_at = func.clock_timestamp() + CLAIM_LEASE

    failed = False
    try:
        async with asyncio.timeout(5.0):
            async with cache_redis(get_settings().CACHE_REDIS_URL) as redis:
                cache = BookDetailCache(redis, payload["cache_prefix"])
                await cache.invalidate(*(UUID(uid) for uid in payload["book_uids"]), strict=True)
    except Exception:
        failed = True

    async with sessions.begin() as session:
        locked = (
            await session.execute(
                select(CatalogOutboxEvent)
                .where(
                    CatalogOutboxEvent.event_id == event_id,
                    CatalogOutboxEvent.claim_token == fence_token,
                    CatalogOutboxEvent.status.in_(OPEN),
                )
                .with_for_update()
            )
        ).scalar_one_or_none()
        if locked is not None:
            if failed:
                if locked.attempts >= MAX_ATTEMPTS:
                    locked.status = "FAILED"
                    locked.claim_token = None
                    locked.last_error = "handler_failed"
                else:
                    locked.claim_token = None
                    locked.last_error = "handler_failed"
                    locked.available_at = func.clock_timestamp() + timedelta(seconds=min(300, 2**locked.attempts))
            else:
                locked.status = "COMPLETED"
                locked.completed_at = func.clock_timestamp()
                locked.claim_token = None
                locked.last_error = None
    return True
