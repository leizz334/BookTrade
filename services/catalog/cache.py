"""Book detail Cache-Aside with Lua fill-lease fencing, negative cache, and origin concurrency guard."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
import logging
from random import randint
from time import perf_counter
from typing import TypeVar
from uuid import UUID, uuid4

from prometheus_client import Counter, Histogram
from pydantic import ValidationError
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy.exc import TimeoutError as PoolTimeout

from bt_common.errors import BookDetailUnavailable

from .config import get_settings
from .schemas import BookDetailModel

logger = logging.getLogger(__name__)
BookLoader = Callable[[], Awaitable[BookDetailModel | None]]
FILL_LEASE_MS = 2000
LOCK_WAIT_SECONDS = 0.2
LOCK_POLL_SECONDS = 0.02
NEGATIVE_TTL = 10
INVALIDATION_BATCH = 250
REDIS_OPERATION_SECONDS = 0.15
T = TypeVar("T")

CATALOG_CACHE = Counter("bt3_catalog_cache_events_total", "Catalog cache outcomes and origin protection", ("outcome",))
CATALOG_REDIS_ERRORS = Counter("bt3_catalog_redis_errors_total", "Catalog cache Redis failures", ("operation",))
CATALOG_ORIGIN = Histogram("bt3_catalog_cache_origin_seconds", "Time spent loading book detail from catalog_db")

FILL_IF_OWNED = """
if redis.call('GET', KEYS[2]) == ARGV[1] then
    redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[3])
    redis.call('DEL', KEYS[2])
    return 1
end
return 0
"""

RELEASE_IF_OWNED = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"""


def cache_redis(url: str) -> Redis:
    return Redis.from_url(url, socket_connect_timeout=0.1, socket_timeout=0.1)


def cache_event(name: str, **fields: float) -> None:
    CATALOG_CACHE.labels(name).inc()
    if "cache_origin_ms" in fields:
        CATALOG_ORIGIN.observe(fields["cache_origin_ms"] / 1000)
    logger.debug("Catalog book detail cache %s", name, extra={"cache_event": name, **fields})


async def redis_operation(operation: Awaitable[T]) -> T:
    async with asyncio.timeout(REDIS_OPERATION_SECONDS):
        return await operation


def redis_failure(operation: str, error: RedisError | TimeoutError) -> None:
    CATALOG_REDIS_ERRORS.labels(operation).inc()
    logger.warning(
        "Catalog cache Redis %s failed (%s)",
        operation,
        type(error).__name__,
        extra={"cache_event": "redis_error", "cache_operation": operation},
    )


class BookDetailCache:
    def __init__(self, redis: Redis, prefix: str) -> None:
        self.redis = redis
        self.prefix = prefix
        self.active_origin = 0

    def key(self, book_uid: UUID) -> str:
        return f"{self.prefix}cache:book-detail:v1:{book_uid}"

    def lock_key(self, book_uid: UUID) -> str:
        return f"{self.key(book_uid)}:fill"

    async def invalidate(self, *book_uids: UUID, strict: bool = False) -> None:
        for offset in range(0, len(book_uids), INVALIDATION_BATCH):
            keys = [
                key
                for uid in book_uids[offset : offset + INVALIDATION_BATCH]
                for key in (self.key(uid), self.lock_key(uid))
            ]
            if not keys:
                continue
            try:
                await redis_operation(self.redis.delete(*keys))
            except (RedisError, TimeoutError) as error:
                redis_failure("invalidate", error)
                if strict:
                    raise

    async def lookup(self, book_uid: UUID) -> tuple[bool, BookDetailModel | None]:
        raw = await redis_operation(self.redis.get(self.key(book_uid)))
        if raw is None:
            return False, None
        if raw in (b"null", "null"):
            return True, None
        try:
            cached = BookDetailModel.model_validate_json(raw)
            if cached.uid == book_uid:
                return True, cached
        except ValidationError:
            pass
        cache_event("invalid_payload")
        return False, None

    async def get_or_load(self, book_uid: UUID, load: BookLoader) -> BookDetailModel | None:
        try:
            hit, cached = await self.lookup(book_uid)
        except (RedisError, TimeoutError) as error:
            redis_failure("read", error)
            return await self.load_origin(load)
        if hit:
            cache_event("negative_hit" if cached is None else "hit")
            return cached

        cache_event("miss")
        lock = self.lock_key(book_uid)
        token = uuid4().hex
        try:
            async with asyncio.timeout(LOCK_WAIT_SECONDS):
                while not await self.redis.set(lock, token, nx=True, px=FILL_LEASE_MS):
                    await asyncio.sleep(LOCK_POLL_SECONDS)
                    hit, cached = await self.lookup(book_uid)
                    if hit:
                        cache_event("coalesced_hit")
                        return cached
        except TimeoutError:
            cache_event("lock_timeout")
            return await self.load_origin(load)
        except RedisError as error:
            redis_failure("lease", error)
            return await self.load_origin(load)

        return await self.fill(book_uid, lock, token, load)

    async def fill(self, book_uid: UUID, lock: str, token: str, load: BookLoader) -> BookDetailModel | None:
        release_needed = True
        try:
            try:
                hit, cached = await self.lookup(book_uid)
            except (RedisError, TimeoutError) as error:
                redis_failure("read_after_lease", error)
                return await self.load_origin(load)
            if hit:
                cache_event("coalesced_hit")
                return cached

            book = await self.load_origin(load)
            encoded = book.model_dump_json() if book is not None else "null"
            ttl = 120 + randint(-15, 15) if book is not None else NEGATIVE_TTL
            try:
                stored = await redis_operation(
                    self.redis.eval(FILL_IF_OWNED, 2, self.key(book_uid), lock, token, encoded, ttl)
                )
                release_needed = False
                if not stored:
                    cache_event("stale_fill_skipped")
            except (RedisError, TimeoutError) as error:
                redis_failure("fill", error)
            return book
        finally:
            if release_needed:
                try:
                    await redis_operation(self.redis.eval(RELEASE_IF_OWNED, 1, lock, token))
                except (RedisError, TimeoutError) as error:
                    redis_failure("release", error)

    async def load_origin(self, load: Callable[[], Awaitable[T]]) -> T:
        s = get_settings()
        if self.active_origin >= s.BOOK_DETAIL_ORIGIN_LIMIT:
            cache_event("origin_rejected")
            raise BookDetailUnavailable()
        self.active_origin += 1
        start = perf_counter()
        try:
            async with asyncio.timeout(s.BOOK_DETAIL_ORIGIN_TIMEOUT_SECONDS):
                return await load()
        except (TimeoutError, PoolTimeout):
            cache_event("origin_timeout")
            raise BookDetailUnavailable() from None
        finally:
            self.active_origin -= 1
            cache_event("origin", cache_origin_ms=(perf_counter() - start) * 1000)


_cache_instance: BookDetailCache | None = None


def get_book_detail_cache() -> BookDetailCache:
    global _cache_instance
    if _cache_instance is None:
        s = get_settings()
        _cache_instance = BookDetailCache(cache_redis(s.CACHE_REDIS_URL), s.REDIS_KEY_PREFIX)
    return _cache_instance


def reset_cache_instance() -> None:
    global _cache_instance
    _cache_instance = None
