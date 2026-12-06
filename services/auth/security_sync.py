"""Dependency-free Redis user security state synchronization helper for Auth API and Worker.

Intentionally imports NO fastapi, fastapi_mail, passlib, bcrypt, or cryptography so auth-worker
processes (supervisor & Celery worker) do not pay ~30 MiB of web/crypto RSS just to sync user_ver.
"""

from __future__ import annotations

import asyncio
from typing import Literal
import uuid

from itsdangerous import URLSafeTimedSerializer
from redis.asyncio import Redis
from redis.exceptions import RedisError

from .config import get_settings

EmailTokenPurpose = Literal["verify", "reset"]
EMAIL_TOKEN_TTL = {"verify": 24 * 60 * 60, "reset": 30 * 60}


def email_token_serializer(purpose: EmailTokenPurpose) -> URLSafeTimedSerializer:
    return URLSafeTimedSerializer(get_settings().EMAIL_TOKEN_SECRET, salt=f"booktrade.email.{purpose}")


def create_email_token(user_uid: uuid.UUID, purpose: EmailTokenPurpose) -> str:
    return email_token_serializer(purpose).dumps(str(user_uid))

# Monotonic user_ver & disabled flag synchronization script: never regresses security_version.
SYNC_USER_SECURITY_LUA = """
local cur = tonumber(redis.call('GET', KEYS[1]) or '0')
local target = tonumber(ARGV[1])
if target > cur then
    redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
elseif cur > 0 then
    redis.call('EXPIRE', KEYS[1], ARGV[2])
end
if ARGV[3] == '0' then
    redis.call('SET', KEYS[2], '1')
else
    redis.call('DEL', KEYS[2])
end
return 1
"""


async def sync_user_security_state_redis(
    user_uid: uuid.UUID,
    *,
    security_version: int,
    is_active: bool,
    redis_client: Redis,
    strict: bool = False,
) -> bool:
    settings = get_settings()
    prefix = f"{settings.REDIS_KEY_PREFIX}auth:"
    ver_key = f"{prefix}user_ver:{user_uid}"
    disabled_key = f"{prefix}user_disabled:{user_uid}"
    ver_ttl = settings.JWT_REFRESH_TOKEN_TTL_SECONDS + 86_400
    try:
        async with asyncio.timeout(0.5):
            await redis_client.eval(
                SYNC_USER_SECURITY_LUA,
                2,
                ver_key,
                disabled_key,
                str(security_version),
                str(ver_ttl),
                "1" if is_active else "0",
            )
        return True
    except (RedisError, TimeoutError, OSError):
        if strict:
            raise
        return False
