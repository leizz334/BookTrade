"""Asymmetric Ed25519 JWT signing, Redis security state sync, email links, and rate limiting."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from hmac import digest
from ipaddress import IPv6Address, ip_address
from pathlib import Path
from time import time
from typing import Any, Literal
import uuid

from cryptography.hazmat.primitives.serialization import load_pem_private_key
from fastapi import Request
from itsdangerous import BadData, URLSafeTimedSerializer
import jwt
from passlib.context import CryptContext
from pydantic import BaseModel, ValidationError
from redis.asyncio import Redis
from redis.exceptions import RedisError

from bt_common.auth_verify import AsymmetricTokenClaims, PublicKeyRing, SecurityStateVerifier
from bt_common.errors import (
    AuthenticationRateLimited,
    AuthenticationUnavailable,
    InvalidEmailToken,
    InvalidToken,
)

from .config import RateLimitRule, get_settings
from .models import AuthUser

passwd_context = CryptContext(schemes=["bcrypt"])
EmailTokenPurpose = Literal["verify", "reset"]
EMAIL_TOKEN_TTL = {"verify": 24 * 60 * 60, "reset": 30 * 60}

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

COUNT_REQUEST_LUA = """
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

_private_key: Any | None = None
_public_ring: PublicKeyRing | None = None
_redis_client: Redis | None = None


def reset_security_cache() -> None:
    global _private_key, _public_ring, _redis_client
    _private_key = None
    _public_ring = None
    _redis_client = None


def get_redis() -> Redis:
    global _redis_client
    if _redis_client is None:
        settings = get_settings()
        _redis_client = Redis.from_url(settings.REDIS_URL, socket_connect_timeout=1.5, socket_timeout=1.5)
    return _redis_client


def set_redis(client: Redis) -> None:
    global _redis_client
    _redis_client = client


def get_private_key() -> Any:
    global _private_key
    if _private_key is None:
        settings = get_settings()
        if settings.JWT_PRIVATE_KEY_PEM:
            pem = settings.JWT_PRIVATE_KEY_PEM.replace("\\n", "\n").strip().encode("utf-8")
        else:
            pem = Path(settings.JWT_PRIVATE_KEY_PATH).read_bytes()
        _private_key = load_pem_private_key(pem, password=None)
    return _private_key


def get_public_key_ring() -> PublicKeyRing:
    global _public_ring
    if _public_ring is None:
        settings = get_settings()
        _public_ring = PublicKeyRing.from_sources(
            public_key_pem=settings.JWT_PUBLIC_KEY_PEM or None,
            public_key_path=settings.JWT_PUBLIC_KEY_PATH or None,
            public_keys_json=settings.JWT_PUBLIC_KEYS_JSON or None,
            default_kid=settings.JWT_KEY_ID,
        )
    return _public_ring


def get_state_verifier() -> SecurityStateVerifier:
    return SecurityStateVerifier(get_redis, lambda: get_settings().REDIS_KEY_PREFIX)


def auth_key_prefix() -> str:
    return f"{get_settings().REDIS_KEY_PREFIX}auth:"


def generate_passwd_hash(password: str) -> str:
    return passwd_context.hash(password)


def verify_password(password: str, password_hash: str) -> bool:
    try:
        return passwd_context.verify(password, password_hash)
    except (TypeError, ValueError):
        return False


def credential_fingerprint(password_hash: str) -> str:
    payload = ("booktrade.credential:" + password_hash).encode("utf-8")
    return digest(get_settings().EMAIL_TOKEN_SECRET.encode("utf-8"), payload, "sha256").hex()


def issue_session_tokens(user: AuthUser, previous: AsymmetricTokenClaims | None = None) -> dict[str, str]:
    settings = get_settings()
    now = int(datetime.now(timezone.utc).timestamp())
    session_id = previous.sid if previous is not None else uuid.uuid4()
    session_exp = previous.session_exp if previous is not None else now + settings.JWT_REFRESH_TOKEN_TTL_SECONDS
    if session_exp <= now:
        raise InvalidToken()

    private_key = get_private_key()
    identity = {"email": user.email, "user_uid": str(user.uid), "role": user.role}
    tokens: dict[str, str] = {}
    for use in ("access", "refresh"):
        exp = min(now + settings.JWT_ACCESS_TOKEN_TTL_SECONDS, session_exp) if use == "access" else session_exp
        claims = {
            "sub": str(user.uid),
            "sid": str(session_id),
            "jti": str(uuid.uuid4()),
            "token_use": use,
            "role": user.role,
            "is_verified": bool(user.is_verified),
            "cred_ver": int(user.security_version),
            "iat": now,
            "exp": exp,
            "session_exp": session_exp,
            "email": user.email,
            # Preserve frontend compatibility (frontend/src/lib/session.ts reads claims.user.role).
            "user": identity,
            "refresh": use == "refresh",
        }
        tokens[f"{use}_token"] = jwt.encode(
            claims,
            private_key,
            algorithm="EdDSA",
            headers={"kid": settings.JWT_KEY_ID},
        )
    return tokens


def ttl_until(expiry: int) -> int:
    remaining = expiry - int(time())
    if remaining <= 0:
        raise InvalidToken()
    return remaining


async def consume_refresh_token(token_id: uuid.UUID, expiry: int) -> None:
    try:
        async with asyncio.timeout(0.5):
            accepted = await get_redis().set(
                f"{auth_key_prefix()}jti:{token_id}", "1", nx=True, ex=ttl_until(expiry)
            )
    except (RedisError, TimeoutError, OSError):
        raise AuthenticationUnavailable() from None
    if not accepted:
        raise InvalidToken()


async def revoke_session(session_id: uuid.UUID, expiry: int) -> None:
    try:
        async with asyncio.timeout(0.5):
            await get_redis().set(
                f"{auth_key_prefix()}session:{session_id}", "1", ex=ttl_until(expiry)
            )
    except (RedisError, TimeoutError, OSError):
        raise AuthenticationUnavailable() from None


async def sync_user_security_state(
    user_uid: uuid.UUID,
    *,
    security_version: int,
    is_active: bool,
    redis_client: Redis | None = None,
    strict: bool = False,
) -> bool:
    settings = get_settings()
    client = redis_client or get_redis()
    ver_key = f"{auth_key_prefix()}user_ver:{user_uid}"
    disabled_key = f"{auth_key_prefix()}user_disabled:{user_uid}"
    ver_ttl = settings.JWT_REFRESH_TOKEN_TTL_SECONDS + 86_400
    try:
        async with asyncio.timeout(0.5):
            await client.eval(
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


def email_token_serializer(purpose: EmailTokenPurpose) -> URLSafeTimedSerializer:
    return URLSafeTimedSerializer(get_settings().EMAIL_TOKEN_SECRET, salt=f"booktrade.email.{purpose}")


def create_email_token(user_uid: uuid.UUID, purpose: EmailTokenPurpose) -> str:
    return email_token_serializer(purpose).dumps(str(user_uid))


def decode_email_token(token: str, purpose: EmailTokenPurpose) -> uuid.UUID:
    try:
        payload = email_token_serializer(purpose).loads(token, max_age=EMAIL_TOKEN_TTL[purpose])
        return uuid.UUID(payload)
    except (BadData, ValueError, TypeError, AttributeError):
        raise InvalidEmailToken() from None


class PasswordResetClaims(BaseModel):
    uid: uuid.UUID
    credential: str


def create_password_reset_token(user: AuthUser) -> str:
    claims = PasswordResetClaims(uid=user.uid, credential=credential_fingerprint(user.password_hash))
    return email_token_serializer("reset").dumps(claims.model_dump(mode="json"))


def decode_password_reset_token(token: str) -> PasswordResetClaims:
    try:
        payload = email_token_serializer("reset").loads(token, max_age=EMAIL_TOKEN_TTL["reset"])
        return PasswordResetClaims.model_validate(payload)
    except (BadData, ValidationError):
        raise InvalidEmailToken() from None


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
    message = f"auth-limit:v1:{scope}:{dimension}:{normalized}".encode("utf-8")
    fingerprint = digest(get_settings().EMAIL_TOKEN_SECRET.encode("utf-8"), message, "sha256").hex()
    return f"{auth_key_prefix()}limit:v1:{scope}:{dimension}:{fingerprint}"


async def enforce_rate_limit(request: Request, scope: str, account: str, rule: RateLimitRule) -> None:
    ip_key = limit_key(scope, "ip", peer_ip(request))
    account_key = limit_key(scope, "account", account)
    try:
        async with asyncio.timeout(0.5):
            wait_ms = await get_redis().eval(
                COUNT_REQUEST_LUA, 2, ip_key, account_key, rule.ip, rule.account, rule.window_seconds * 1000
            )
    except (RedisError, TimeoutError, OSError):
        raise AuthenticationUnavailable() from None
    if wait_ms:
        raise AuthenticationRateLimited((wait_ms + 999) // 1000)
