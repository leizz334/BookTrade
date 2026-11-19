from time import time
from uuid import UUID

from redis.asyncio import Redis
from redis.exceptions import RedisError

from src.config import Config
from src.errors import AuthenticationUnavailable, InvalidToken

AUTH_KEY_PREFIX = f"{Config.REDIS_KEY_PREFIX}auth:"
token_blocklist = Redis.from_url(Config.REDIS_URL, socket_connect_timeout=3, socket_timeout=3)


def ttl_until(expiry: int) -> int:
    remaining = expiry - int(time())
    if remaining <= 0:
        raise InvalidToken()
    return remaining


async def token_is_revoked(session_id: UUID, token_id: UUID) -> bool:
    try:
        return bool(await token_blocklist.exists(
            f"{AUTH_KEY_PREFIX}session:{session_id}", f"{AUTH_KEY_PREFIX}jti:{token_id}"
        ))
    except RedisError:
        raise AuthenticationUnavailable() from None


async def consume_refresh_token(token_id: UUID, expiry: int) -> None:
    try:
        accepted = await token_blocklist.set(
            f"{AUTH_KEY_PREFIX}jti:{token_id}", "1", nx=True, ex=ttl_until(expiry)
        )
    except RedisError:
        raise AuthenticationUnavailable() from None
    if not accepted:
        raise InvalidToken()


async def revoke_session(session_id: UUID, expiry: int) -> None:
    try:
        await token_blocklist.set(
            f"{AUTH_KEY_PREFIX}session:{session_id}", "1", ex=ttl_until(expiry)
        )
    except RedisError:
        raise AuthenticationUnavailable() from None
