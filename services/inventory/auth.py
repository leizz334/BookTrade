"""Local Ed25519 JWT + Redis security-state verification for Inventory Service (zero Auth RPC)."""

from __future__ import annotations

from fastapi import Depends
from redis.asyncio import Redis

from bt_common.auth_verify import (
    AuthenticatedActor,
    PublicKeyRing,
    SecurityStateVerifier,
    make_bearer_dependency,
)
from bt_common.errors import InsufficientPermission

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
    if actor.role not in {"user", "admin"}:
        raise InsufficientPermission()
    return actor


async def require_admin(actor: AuthenticatedActor = Depends(standard_actor)) -> AuthenticatedActor:
    if actor.role != "admin":
        raise InsufficientPermission()
    return actor
