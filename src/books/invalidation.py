"""Persist detail invalidations alongside catalog updates; DEL is safe to repeat."""

from uuid import UUID

from sqlmodel.ext.asyncio.session import AsyncSession

from src.config import Config
from src.outbox.service import Sessions, enqueue

from .cache import INVALIDATION_BATCH, BookDetailCache, book_detail_cache, cache_redis

INVALIDATE_DETAIL = "books.detail.invalidate"


def queue_invalidation(session: AsyncSession, *book_uids: UUID | None) -> None:
    ids = list(dict.fromkeys(str(uid) for uid in book_uids if uid is not None))
    for offset in range(0, len(ids), INVALIDATION_BATCH):
        enqueue(session, INVALIDATE_DETAIL, {
            "book_uids": ids[offset:offset + INVALIDATION_BATCH], "cache_prefix": book_detail_cache.prefix,
        })


async def deliver_invalidation(_sessions: Sessions, payload: dict) -> None:
    async with cache_redis(Config.cache_redis_url) as redis:
        cache = BookDetailCache(redis, payload["cache_prefix"])
        await cache.invalidate(*(UUID(uid) for uid in payload["book_uids"]), strict=True)
