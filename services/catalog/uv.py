"""Best-effort daily distinct anonymous catalog visitors using CATALOG_TELEMETRY_SECRET."""

from __future__ import annotations

from datetime import UTC, date, datetime, time, timedelta
from hmac import digest
from uuid import UUID, uuid4

from fastapi import Request, Response
from itsdangerous import BadData, URLSafeTimedSerializer
from redis.exceptions import RedisError

from .cache import get_book_detail_cache, redis_failure, redis_operation
from .config import get_settings

COOKIE = "booktrade_visitor"
COOKIE_TTL = 30 * 24 * 60 * 60
RETENTION_DAYS = 7
ADD_VISITOR_LUA = """
redis.call('PFADD', KEYS[1], ARGV[1])
redis.call('EXPIREAT', KEYS[1], ARGV[2])
"""


def today_utc() -> date:
    return datetime.now(UTC).date()


def uv_key(day: date) -> str:
    return f"{get_book_detail_cache().prefix}discovery:v1:uv:{day.isoformat()}"


def expiry(day: date) -> int:
    return int(datetime.combine(day + timedelta(days=RETENTION_DAYS + 1), time.min, UTC).timestamp())


def visitor(request: Request, response: Response) -> UUID:
    s = get_settings()
    signer = URLSafeTimedSerializer(s.CATALOG_TELEMETRY_SECRET, salt="booktrade-visitor-v1")
    token = request.cookies.get(COOKIE, "")
    if token and len(token) <= 200:
        try:
            return UUID(signer.loads(token, max_age=COOKIE_TTL))
        except (BadData, ValueError, AttributeError, TypeError):
            pass
    uid = uuid4()
    response.set_cookie(
        COOKIE,
        signer.dumps(str(uid)),
        max_age=COOKIE_TTL,
        httponly=True,
        secure=s.BOOK_UV_COOKIE_SECURE or request.url.scheme == "https",
        samesite="lax",
    )
    return uid


async def record_visit(day: date, uid: UUID) -> None:
    secret = get_settings().CATALOG_TELEMETRY_SECRET.encode("utf-8")
    member = digest(secret, f"book-uv:{day}:{uid}".encode("utf-8"), "sha256")
    try:
        await redis_operation(get_book_detail_cache().redis.eval(ADD_VISITOR_LUA, 1, uv_key(day), member, expiry(day)))
    except (RedisError, TimeoutError) as error:
        redis_failure("uv_add", error)


async def observe_catalog(request: Request, response: Response) -> None:
    if get_settings().BOOK_UV_ENABLED:
        response.headers["Cache-Control"] = "private, no-store"
        await record_visit(today_utc(), visitor(request, response))


async def estimate(day: date) -> int | None:
    if not get_settings().BOOK_UV_ENABLED:
        return None
    try:
        return await redis_operation(get_book_detail_cache().redis.pfcount(uv_key(day)))
    except (RedisError, TimeoutError) as error:
        redis_failure("uv_read", error)
        return None
