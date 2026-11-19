import logging
from collections.abc import Awaitable, Callable
from random import randint
from uuid import UUID

from pydantic import ValidationError
from redis.asyncio import Redis
from redis.exceptions import RedisError

from src.config import Config

from .schemas import BookDetailModel


logger = logging.getLogger(__name__)
BookLoader = Callable[[], Awaitable[BookDetailModel | None]]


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
        book = await self.load_origin(load)
        if book is not None:
            try:
                await self.redis.set(key, book.model_dump_json(), ex=120 + randint(-15, 15))
            except RedisError as error:
                redis_failure("fill", error)
        return book

    async def load_origin(self, load: BookLoader) -> BookDetailModel | None:
        cache_event("origin")
        return await load()


book_detail_cache = BookDetailCache(cache_redis(Config.REDIS_URL), Config.REDIS_KEY_PREFIX)
