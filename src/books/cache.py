import logging
from collections.abc import Awaitable, Callable
from random import randint
from uuid import UUID, uuid4

from pydantic import ValidationError
from redis.asyncio import Redis
from redis.exceptions import RedisError

from src.config import Config

from .schemas import BookDetailModel


logger = logging.getLogger(__name__)
BookLoader = Callable[[], Awaitable[BookDetailModel | None]]
FILL_LEASE_MS = 2000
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


def cache_event(name: str) -> None:
    logger.debug("Book detail cache %s", name, extra={"cache_event": name})


def redis_failure(operation: str, error: RedisError) -> None:
    logger.warning(
        "Book detail cache Redis %s failed (%s)", operation, type(error).__name__,
        extra={"cache_event": "redis_error", "cache_operation": operation},
    )


class BookDetailCache:
    def __init__(self, redis: Redis, prefix: str) -> None:
        self.redis = redis
        self.prefix = prefix

    def key(self, book_uid: UUID) -> str:
        return f"{self.prefix}cache:book-detail:v1:{book_uid}"

    def lock_key(self, book_uid: UUID) -> str:
        return f"{self.key(book_uid)}:fill"

    async def invalidate(self, *book_uids: UUID) -> None:
        for offset in range(0, len(book_uids), 250):
            keys = [
                key
                for uid in book_uids[offset:offset + 250]
                for key in (self.key(uid), self.lock_key(uid))
            ]
            try:
                await self.redis.delete(*keys)
            except RedisError as error:
                redis_failure("invalidate", error)

    async def get_or_load(self, book_uid: UUID, load: BookLoader) -> BookDetailModel | None:
        key = self.key(book_uid)
        try:
            raw = await self.redis.get(key)
        except RedisError as error:
            redis_failure("read", error)
            return await self.load_origin(load)

        if raw is not None:
            try:
                cached = BookDetailModel.model_validate_json(raw)
                if cached.uid == book_uid:
                    cache_event("hit")
                    return cached
            except ValidationError:
                pass
            cache_event("invalid_payload")

        cache_event("miss")
        lock = self.lock_key(book_uid)
        token = uuid4().hex
        try:
            await self.redis.set(lock, token, px=FILL_LEASE_MS)
        except RedisError as error:
            redis_failure("lease", error)
            return await self.load_origin(load)

        try:
            book = await self.load_origin(load)
            if book is not None:
                try:
                    stored = await self.redis.eval(
                        FILL_IF_OWNED, 2, key, lock, token, book.model_dump_json(), 120 + randint(-15, 15),
                    )
                    if not stored:
                        cache_event("stale_fill_skipped")
                except RedisError as error:
                    redis_failure("fill", error)
            return book
        finally:
            try:
                await self.redis.eval(RELEASE_IF_OWNED, 1, lock, token)
            except RedisError as error:
                redis_failure("release", error)

    async def load_origin(self, load: BookLoader) -> BookDetailModel | None:
        cache_event("origin")
        return await load()


book_detail_cache = BookDetailCache(cache_redis(Config.REDIS_URL), Config.REDIS_KEY_PREFIX)
