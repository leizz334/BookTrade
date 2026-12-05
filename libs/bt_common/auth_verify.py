"""Local asymmetric JWT verification + critical Redis security state checks.

Downstream services verify Ed25519 (EdDSA) / RS256 signatures locally with
read-only public keys and validate session/jti/user_ver/disabled state in
redis-critical with strict fail-closed semantics (503 on Redis unavailability).
"""

import asyncio
from collections.abc import Callable, Sequence
import json
from pathlib import Path
from typing import Any, Literal
from uuid import UUID

from cryptography.hazmat.primitives.serialization import load_pem_public_key
from fastapi import Depends, Request
from fastapi.security import HTTPBearer
import jwt
from pydantic import BaseModel, StrictInt, ValidationError
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError, RedisError

from .errors import (
    AccessTokenRequired,
    AccountDisabled,
    AccountNotVerified,
    AuthenticationUnavailable,
    InsufficientPermission,
    InvalidToken,
    RefreshTokenRequired,
    RevokedToken,
)

ALLOWED_ASYMMETRIC_ALGS = frozenset({"EdDSA", "RS256"})
REDIS_AUTH_TIMEOUT_SECONDS = 0.5


class AsymmetricTokenClaims(BaseModel):
    sub: UUID
    sid: UUID
    jti: UUID
    token_use: Literal["access", "refresh"]
    role: str
    is_verified: bool
    cred_ver: StrictInt
    iat: StrictInt
    exp: StrictInt
    session_exp: StrictInt
    email: str | None = None


class AuthenticatedActor(BaseModel):
    uid: UUID
    sid: UUID
    jti: UUID
    role: str
    is_verified: bool
    cred_ver: int
    email: str | None = None
    token_use: Literal["access", "refresh"] = "access"
    iat: int = 0
    exp: int = 0
    session_exp: int = 0


class PublicKeyRing:
    """Read-only asymmetric public key ring supporting key-id (kid) rotation."""

    def __init__(self, keys: dict[str, Any], default_kid: str | None = None) -> None:
        if not keys:
            raise ValueError("PublicKeyRing requires at least one public key")
        self._keys = keys
        self._default_kid = default_kid or next(iter(keys))

    @classmethod
    def from_pem(cls, pem_text: str, kid: str = "default") -> "PublicKeyRing":
        key = load_pem_public_key(pem_text.encode("utf-8"))
        return cls({kid: key}, default_kid=kid)

    @classmethod
    def from_sources(
        cls,
        *,
        public_key_pem: str | None = None,
        public_key_path: str | None = None,
        public_keys_json: str | None = None,
        default_kid: str = "bt3-auth-ed25519-v1",
    ) -> "PublicKeyRing":
        keys: dict[str, Any] = {}
        if public_keys_json:
            raw = json.loads(public_keys_json)
            for kid, pem in raw.items():
                keys[str(kid)] = load_pem_public_key(str(pem).encode("utf-8"))
        if public_key_pem:
            normalized = public_key_pem.replace("\\n", "\n").strip()
            keys[default_kid] = load_pem_public_key(normalized.encode("utf-8"))
        if public_key_path and Path(public_key_path).is_file():
            pem_bytes = Path(public_key_path).read_bytes()
            keys[default_kid] = load_pem_public_key(pem_bytes)
        if not keys:
            raise ValueError("No asymmetric JWT public key configured")
        return cls(keys, default_kid=default_kid if default_kid in keys else next(iter(keys)))

    def resolve(self, kid: str | None) -> Any:
        if kid is not None:
            if kid not in self._keys:
                raise InvalidToken()
            return self._keys[kid]
        if len(self._keys) == 1:
            return self._keys[self._default_kid]
        raise InvalidToken()


def verify_asymmetric_token(
    token: str,
    key_ring: PublicKeyRing,
    *,
    expected_use: Literal["access", "refresh"] = "access",
) -> AsymmetricTokenClaims:
    try:
        header = jwt.get_unverified_header(token)
    except jwt.PyJWTError:
        raise InvalidToken() from None
    alg = header.get("alg")
    if alg not in ALLOWED_ASYMMETRIC_ALGS:
        raise InvalidToken()
    public_key = key_ring.resolve(header.get("kid"))
    try:
        payload = jwt.decode(
            token,
            public_key,
            algorithms=[alg],
            options={"require": ["sub", "sid", "jti", "token_use", "role", "is_verified", "cred_ver", "iat", "exp", "session_exp"]},
        )
        claims = AsymmetricTokenClaims.model_validate(payload)
    except (jwt.PyJWTError, ValidationError):
        raise InvalidToken() from None
    if claims.cred_ver < 1:
        raise InvalidToken()
    if not claims.iat < claims.exp <= claims.session_exp:
        raise InvalidToken()
    if claims.token_use == "refresh" and claims.exp != claims.session_exp:
        raise InvalidToken()
    if claims.token_use != expected_use:
        if expected_use == "access":
            raise AccessTokenRequired()
        raise RefreshTokenRequired()
    return claims


class SecurityStateVerifier:
    """Checks session revocation, jti blocklist, user_ver floor, and ban flag in one Redis MGET."""

    def __init__(self, redis_provider: Callable[[], Redis], prefix_provider: Callable[[], str]) -> None:
        self._redis_provider = redis_provider
        self._prefix_provider = prefix_provider

    def _keys(self, claims: AsymmetricTokenClaims) -> tuple[str, str, str, str]:
        base = f"{self._prefix_provider()}auth:"
        return (
            f"{base}session:{claims.sid}",
            f"{base}jti:{claims.jti}",
            f"{base}user_ver:{claims.sub}",
            f"{base}user_disabled:{claims.sub}",
        )

    async def verify_claims(self, claims: AsymmetricTokenClaims, *, require_verified: bool = True) -> AuthenticatedActor:
        session_key, jti_key, user_ver_key, disabled_key = self._keys(claims)
        redis_client = self._redis_provider()
        try:
            async with asyncio.timeout(REDIS_AUTH_TIMEOUT_SECONDS):
                for attempt in range(2):
                    try:
                        session_val, jti_val, user_ver_raw, disabled_val = await redis_client.mget(
                            session_key, jti_key, user_ver_key, disabled_key
                        )
                        break
                    except RedisConnectionError:
                        # One clean reconnect attempt for a dead pooled socket after Redis restart;
                        # stays strictly inside the 0.5s fail-closed budget.
                        if attempt == 1:
                            raise
        except (RedisError, TimeoutError, OSError):
            raise AuthenticationUnavailable() from None

        if disabled_val is not None:
            raise AccountDisabled()
        if session_val is not None or jti_val is not None:
            raise RevokedToken()
        if user_ver_raw is not None:
            try:
                min_ver = int(user_ver_raw.decode("ascii") if isinstance(user_ver_raw, bytes) else user_ver_raw)
            except (ValueError, UnicodeDecodeError):
                raise AuthenticationUnavailable() from None
            if claims.cred_ver < min_ver:
                raise RevokedToken()
        if require_verified and not claims.is_verified:
            raise AccountNotVerified()
        return AuthenticatedActor(
            uid=claims.sub,
            sid=claims.sid,
            jti=claims.jti,
            role=claims.role,
            is_verified=claims.is_verified,
            cred_ver=claims.cred_ver,
            email=claims.email,
            token_use=claims.token_use,
            iat=claims.iat,
            exp=claims.exp,
            session_exp=claims.session_exp,
        )


def make_bearer_dependency(
    *,
    key_ring_provider: Callable[[], PublicKeyRing],
    state_verifier: SecurityStateVerifier,
    expected_use: Literal["access", "refresh"] = "access",
    require_verified: bool = True,
):
    scheme = HTTPBearer(auto_error=False)

    async def dependency(request: Request) -> AuthenticatedActor:
        credentials = await scheme(request)
        if credentials is None:
            raise InvalidToken()
        claims = verify_asymmetric_token(credentials.credentials, key_ring_provider(), expected_use=expected_use)
        return await state_verifier.verify_claims(claims, require_verified=require_verified)

    return dependency


def make_role_checker(
    actor_dependency: Callable[..., Any],
    allowed_roles: Sequence[str],
    *,
    live_authorizer: Callable[[AuthenticatedActor], Any] | None = None,
):
    allowed = frozenset(allowed_roles)

    async def dependency(actor: AuthenticatedActor = Depends(actor_dependency)) -> AuthenticatedActor:
        if live_authorizer is not None:
            actor = await live_authorizer(actor)
        if actor.role not in allowed:
            raise InsufficientPermission()
        return actor

    return dependency


def require_owner_or_admin(actor: AuthenticatedActor, owner_uid: UUID | None) -> None:
    if actor.role == "admin" or (actor.role == "user" and owner_uid is not None and actor.uid == owner_uid):
        return
    raise InsufficientPermission()
