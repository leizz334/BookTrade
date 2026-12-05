"""Popular books ZSet ranking backed by redis-cache and isolated CATALOG_TELEMETRY_SECRET."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from hmac import digest
from typing import Literal
from uuid import UUID

from redis.exceptions import RedisError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from .cache import get_book_detail_cache, redis_failure, redis_operation
from .config import get_settings
from .models import BookLifecycleStatus, CatalogBook
from .schemas import BookDetailModel, PopularBook, PopularBooks

Window = Literal["day", "week"]
MAX_CANDIDATES = 250
HEAT_TTL = 600
HEAT_LIMIT = 20

SCORE_LUA = """
local quota = tonumber(redis.call('GET', KEYS[3]) or '0')
if quota >= tonumber(ARGV[5]) or redis.call('EXISTS', KEYS[4]) == 1 then return 0 end
for i = 1, 2 do
    local kind = redis.call('TYPE', KEYS[i]).ok
    if kind ~= 'none' and kind ~= 'zset' then return redis.error_reply('invalid ranking key type') end
end
if quota == 0 then redis.call('SET', KEYS[3], 1, 'EX', ARGV[4])
else redis.call('INCR', KEYS[3]) end
redis.call('SET', KEYS[4], 1, 'EX', ARGV[4])
redis.call('ZINCRBY', KEYS[1], 1, ARGV[1])
redis.call('ZINCRBY', KEYS[2], 1, ARGV[1])
redis.call('EXPIREAT', KEYS[1], ARGV[2])
redis.call('EXPIREAT', KEYS[2], ARGV[3])
return 1
"""


def namespace() -> str:
    return f"{get_book_detail_cache().prefix}discovery:v1:{{heat}}"


def bounds(window: Window, now: datetime) -> tuple[datetime, datetime]:
    midnight = now.astimezone(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    if window == "day":
        return midnight, midnight + timedelta(days=1)
    start = midnight - timedelta(days=midnight.weekday())
    return start, start + timedelta(days=7)


def ranking_key(window: Window, now: datetime) -> str:
    start, _ = bounds(window, now)
    return f"{namespace()}:{window}:{start.date().isoformat()}"


async def record_view(book_uid: UUID, peer: str | None, *, now: datetime | None = None) -> bool:
    if peer is None:
        return False
    now = now or datetime.now(UTC)
    day, day_end = bounds("day", now)
    _, week_end = bounds("week", now)
    secret = get_settings().CATALOG_TELEMETRY_SECRET.encode("utf-8")
    actor = digest(secret, f"book-heat:{peer}".encode("utf-8"), "sha256").hex()[:32]
    base = namespace()
    cache = get_book_detail_cache()
    try:
        return bool(
            await redis_operation(
                cache.redis.eval(
                    SCORE_LUA,
                    4,
                    ranking_key("day", now),
                    ranking_key("week", now),
                    f"{base}:limit:{actor}",
                    f"{base}:seen:{day.date()}:{actor}:{book_uid}",
                    str(book_uid),
                    int((day_end + timedelta(days=2)).timestamp()),
                    int((week_end + timedelta(days=2)).timestamp()),
                    HEAT_TTL,
                    HEAT_LIMIT,
                )
            )
        )
    except (RedisError, TimeoutError) as error:
        redis_failure("rank_score", error)
        return False


async def candidates(window: Window, limit: int, *, now: datetime) -> list[tuple[UUID, int]] | None:
    cache = get_book_detail_cache()
    try:
        raw = await redis_operation(cache.redis.zrevrange(ranking_key(window, now), 0, limit - 1, withscores=True))
    except (RedisError, TimeoutError) as error:
        redis_failure("rank_read", error)
        return None
    result: list[tuple[UUID, int]] = []
    for member, score in raw:
        try:
            uid = UUID(member.decode("ascii") if isinstance(member, bytes) else member)
            if score > 0 and score.is_integer():
                result.append((uid, int(score)))
        except (ValueError, AttributeError):
            continue
    return result


async def ranked_books(session: AsyncSession, window: Window, limit: int, *, now: datetime) -> PopularBooks:
    start, end = bounds(window, now)
    ordered = await candidates(window, MAX_CANDIDATES, now=now)
    items: list[PopularBook] = []
    if ordered:
        async def load():
            rows = (
                await session.execute(
                    select(CatalogBook).where(
                        CatalogBook.uid.in_([uid for uid, _ in ordered]),
                        CatalogBook.lifecycle_status == BookLifecycleStatus.ACTIVE,
                    )
                )
            ).scalars().all()
            valid = {row.uid: BookDetailModel.model_validate(row, from_attributes=True) for row in rows}
            return [PopularBook(book=valid[uid], score=score) for uid, score in ordered if uid in valid][:limit]

        items = await get_book_detail_cache().load_origin(load)
    return PopularBooks(window=window, starts_at=start, ends_at=end, available=ordered is not None, items=items)
