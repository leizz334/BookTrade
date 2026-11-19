"""Fixed windows for sensitive authentication and email requests."""

import asyncio
from hmac import digest
from ipaddress import IPv6Address, ip_address

from fastapi import Request
from redis.exceptions import RedisError

from src.config import Config, RateLimitRule
from src.db import redis as redis_store
from src.errors import AuthenticationRateLimited, AuthenticationUnavailable


COUNT_REQUEST = """
local window = tonumber(ARGV[3])
local wait_ms = 0
for i, key in ipairs(KEYS) do
    local current = tonumber(redis.call('GET', key) or '0')
    if current >= tonumber(ARGV[i]) then
        local ttl = redis.call('PTTL', key)
        if ttl < 0 then
            redis.call('PEXPIRE', key, window)
            ttl = window
        end
        wait_ms = math.max(wait_ms, ttl, 1)
    end
end
if wait_ms > 0 then
    return wait_ms
end
for _, key in ipairs(KEYS) do
    if redis.call('INCR', key) == 1 or redis.call('PTTL', key) < 0 then
        redis.call('PEXPIRE', key, window)
    end
end
return 0
"""


def peer_ip(request: Request) -> str:
    if request.client is None:
        return "unknown"
    try:
        address = ip_address(request.client.host.split("%", 1)[0])
    except ValueError:
        return "unknown"
    if isinstance(address, IPv6Address) and address.ipv4_mapped is not None:
        return str(address.ipv4_mapped)
    return str(address)


def limit_key(scope: str, dimension: str, identifier: str) -> str:
    normalized = identifier.strip().lower()
    message = f"auth-limit:v1:{scope}:{dimension}:{normalized}".encode()
    fingerprint = digest(Config.JWT_SECRET.encode(), message, "sha256").hex()
    return f"{redis_store.AUTH_KEY_PREFIX}limit:v1:{scope}:{dimension}:{fingerprint}"


async def enforce_rate_limit(request: Request, scope: str, account: str, rule: RateLimitRule) -> None:
    ip_key = limit_key(scope, "ip", peer_ip(request))
    account_key = limit_key(scope, "account", account)
    try:
        async with asyncio.timeout(0.5):
            wait_ms = await redis_store.token_blocklist.eval(
                COUNT_REQUEST, 2, ip_key, account_key, rule.ip, rule.account, rule.window_seconds * 1000,
            )
    except (RedisError, TimeoutError):
        raise AuthenticationUnavailable() from None
    if wait_ms:
        raise AuthenticationRateLimited((wait_ms + 999) // 1000)
