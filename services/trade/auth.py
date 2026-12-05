"""Trade authentication dependencies: local Ed25519 + critical Redis (ZERO Auth RPC on orders/listings/flash)."""

from __future__ import annotations

from fastapi import Depends, Request
from redis.asyncio import Redis

from bt_common.auth_verify import (
    AuthenticatedActor,
    PublicKeyRing,
    SecurityStateVerifier,
    make_bearer_dependency,
)
from bt_common.errors import (
    AccountDisabled,
    AccountNotVerified,
    AuthenticationUnavailable,
    InsufficientPermission,
    InvalidToken,
    RevokedToken,
)
from bt_common.http_client import InternalClientError, TimeoutProfile

from .config import get_settings

_public_ring: PublicKeyRing | None = None
_critical_redis: Redis | None = None


def get_critical_redis() -> Redis:
    global _critical_redis
    if _critical_redis is None:
        _critical_redis = Redis.from_url(get_settings().REDIS_URL, socket_connect_timeout=1.5, socket_timeout=1.5)
    return _critical_redis


def get_public_key_ring() -> PublicKeyRing:
    global _public_ring
    if _public_ring is None:
        s = get_settings()
        _public_ring = PublicKeyRing.from_sources(
            public_key_pem=s.JWT_PUBLIC_KEY_PEM or None,
            public_key_path=s.JWT_PUBLIC_KEY_PATH or None,
            public_keys_json=s.JWT_PUBLIC_KEYS_JSON or None,
            default_kid=s.JWT_KEY_ID,
        )
    return _public_ring


def reset_auth_cache() -> None:
    global _public_ring, _critical_redis
    _public_ring = None
    _critical_redis = None


standard_actor = make_bearer_dependency(
    key_ring_provider=get_public_key_ring,
    state_verifier=SecurityStateVerifier(get_critical_redis, lambda: get_settings().REDIS_KEY_PREFIX),
    expected_use="access",
    require_verified=True,
)


async def require_user_or_admin(actor: AuthenticatedActor = Depends(standard_actor)) -> AuthenticatedActor:
    """High-throughput local verification (Ed25519 + single Redis MGET): ZERO Auth HTTP RPC."""
    if actor.role not in {"user", "admin"}:
        raise InsufficientPermission()
    return actor


async def require_live_admin_or_owner_actor(
    request: Request,
    actor: AuthenticatedActor = Depends(standard_actor),
) -> AuthenticatedActor:
    """For high-sensitivity admin actions (when role=='admin', verify live state with Auth)."""
    if actor.role not in {"user", "admin"}:
        raise InsufficientPermission()
    if actor.role != "admin":
        return actor
    auth_client = request.app.state.auth_client
    try:
        resp = await auth_client.get(
            f"/internal/v1/auth/users/{actor.uid}/status",
            timeout=TimeoutProfile(connect=0.3, read=0.8, write=0.5, pool=0.5),
            retries=1,
        )
    except InternalClientError:
        raise AuthenticationUnavailable() from None
    if resp.status_code == 404:
        raise InvalidToken()
    if resp.status_code != 200:
        raise AuthenticationUnavailable()
    data = resp.json()
    if not data.get("is_active", True):
        raise AccountDisabled()
    if not data.get("is_verified", False):
        raise AccountNotVerified()
    if int(data.get("security_version", 0)) != actor.cred_ver:
        raise RevokedToken()
    if data.get("role") != "admin":
        raise InsufficientPermission()
    return actor
