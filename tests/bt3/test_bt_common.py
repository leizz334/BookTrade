"""Unit tests for libs/bt_common (errors, internal HMAC auth, asymmetric JWT, Redis state, HTTPX client)."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
from uuid import uuid4

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from fastapi import FastAPI
import httpx
import jwt
import pytest
from redis.exceptions import ConnectionError as RedisConnectionError

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "libs") not in sys.path:
    sys.path.insert(0, str(ROOT / "libs"))

from bt_common.auth_verify import (  # noqa: E402
    PublicKeyRing,
    SecurityStateVerifier,
    make_bearer_dependency,
    make_role_checker,
    require_owner_or_admin,
    verify_asymmetric_token,
)
from bt_common.errors import (  # noqa: E402
    AccessTokenRequired,
    AccountDisabled,
    AccountNotVerified,
    AuthenticationUnavailable,
    InsufficientPermission,
    InvalidToken,
    RefreshTokenRequired,
    RevokedToken,
    register_common_errors,
)
from bt_common.http_client import InternalHTTPClient, InternalTimeoutError, TimeoutProfile  # noqa: E402
from bt_common.internal_auth import require_internal_service, sign_internal_request  # noqa: E402
from bt_common.telemetry import request_context  # noqa: E402


def _make_keypair() -> tuple[Ed25519PrivateKey, str]:
    priv = Ed25519PrivateKey.generate()
    pub_pem = priv.public_key().public_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PublicFormat.SubjectPublicKeyInfo,
    ).decode("ascii")
    return priv, pub_pem


def _sign_token(
    priv: Ed25519PrivateKey,
    *,
    kid: str = "k1",
    uid=None,
    sid=None,
    jti=None,
    token_use: str = "access",
    role: str = "user",
    is_verified: bool = True,
    cred_ver: int = 1,
    ttl: int = 900,
    session_ttl: int = 3600,
) -> str:
    now = int(datetime.now(timezone.utc).timestamp())
    session_exp = now + session_ttl
    exp = session_exp if token_use == "refresh" else min(now + ttl, session_exp)
    claims = {
        "sub": str(uid or uuid4()),
        "sid": str(sid or uuid4()),
        "jti": str(jti or uuid4()),
        "token_use": token_use,
        "role": role,
        "is_verified": is_verified,
        "cred_ver": cred_ver,
        "iat": now,
        "exp": exp,
        "session_exp": session_exp,
        "email": "tester@example.org",
    }
    return jwt.encode(claims, priv, algorithm="EdDSA", headers={"kid": kid})


def test_asymmetric_jwt_verify_kid_rotation_and_alg_confusion_rejected():
    priv1, pub1 = _make_keypair()
    priv2, pub2 = _make_keypair()
    ring = PublicKeyRing.from_sources(
        public_keys_json=f'{{"k1": {pub1!r}, "k2": {pub2!r}}}'.replace("'", '"'),
        default_kid="k1",
    )

    access = _sign_token(priv1, kid="k1", role="admin", cred_ver=3)
    claims = verify_asymmetric_token(access, ring, expected_use="access")
    assert claims.role == "admin" and claims.cred_ver == 3 and claims.is_verified is True

    rotated = _sign_token(priv2, kid="k2", token_use="refresh")
    r_claims = verify_asymmetric_token(rotated, ring, expected_use="refresh")
    assert r_claims.token_use == "refresh"

    with pytest.raises(AccessTokenRequired):
        verify_asymmetric_token(rotated, ring, expected_use="access")
    with pytest.raises(RefreshTokenRequired):
        verify_asymmetric_token(access, ring, expected_use="refresh")

    # Unknown kid must be rejected.
    unknown_kid = _sign_token(priv1, kid="k99")
    with pytest.raises(InvalidToken):
        verify_asymmetric_token(unknown_kid, ring)

    # Symmetric HS256 tokens must be rejected by the asymmetric verifier.
    hs_forged = jwt.encode(
        {
            "sub": str(uuid4()),
            "sid": str(uuid4()),
            "jti": str(uuid4()),
            "token_use": "access",
            "role": "admin",
            "is_verified": True,
            "cred_ver": 1,
            "iat": int(datetime.now(timezone.utc).timestamp()),
            "exp": int((datetime.now(timezone.utc) + timedelta(minutes=10)).timestamp()),
            "session_exp": int((datetime.now(timezone.utc) + timedelta(hours=1)).timestamp()),
        },
        "symmetric-secret-not-allowed",
        algorithm="HS256",
        headers={"kid": "k1"},
    )
    with pytest.raises(InvalidToken):
        verify_asymmetric_token(hs_forged, ring)


def test_security_state_verifier_revocation_version_ban_and_redis_fail_closed():
    priv, pub = _make_keypair()
    ring = PublicKeyRing.from_pem(pub, kid="k1")
    token = _sign_token(priv, kid="k1", cred_ver=2, role="user")
    claims = verify_asymmetric_token(token, ring)

    class FakeRedis:
        def __init__(self, values, *, fail: bool = False):
            self.values = values
            self.fail = fail
            self.seen_keys = None

        async def mget(self, *keys):
            self.seen_keys = keys
            if self.fail:
                raise RedisConnectionError("redis down")
            return self.values

    async def scenario():
        # 1. Valid state
        ok_redis = FakeRedis([None, None, b"2", None])
        verifier = SecurityStateVerifier(lambda: ok_redis, lambda: "bt3:test:")
        actor = await verifier.verify_claims(claims)
        assert actor.uid == claims.sub and actor.cred_ver == 2
        assert ok_redis.seen_keys == (
            f"bt3:test:auth:session:{claims.sid}",
            f"bt3:test:auth:jti:{claims.jti}",
            f"bt3:test:auth:user_ver:{claims.sub}",
            f"bt3:test:auth:user_disabled:{claims.sub}",
        )

        # 2. Session logout
        with pytest.raises(RevokedToken):
            await SecurityStateVerifier(lambda: FakeRedis([b"1", None, b"2", None]), lambda: "bt3:test:").verify_claims(claims)

        # 3. Specific jti revoked
        with pytest.raises(RevokedToken):
            await SecurityStateVerifier(lambda: FakeRedis([None, b"1", b"2", None]), lambda: "bt3:test:").verify_claims(claims)

        # 4. Password reset / role change bumped user_ver > token.cred_ver
        with pytest.raises(RevokedToken):
            await SecurityStateVerifier(lambda: FakeRedis([None, None, b"3", None]), lambda: "bt3:test:").verify_claims(claims)

        # 5. Account banned / disabled
        with pytest.raises(AccountDisabled):
            await SecurityStateVerifier(lambda: FakeRedis([None, None, b"2", b"1"]), lambda: "bt3:test:").verify_claims(claims)

        # 6. Unverified claim rejected
        unverified_claims = verify_asymmetric_token(_sign_token(priv, kid="k1", is_verified=False), ring)
        with pytest.raises(AccountNotVerified):
            await SecurityStateVerifier(lambda: FakeRedis([None, None, None, None]), lambda: "bt3:test:").verify_claims(unverified_claims)

        # 7. Stale pooled socket recovers on single reconnect; persistent Redis outage fails closed (503)
        class FlakyOnceRedis:
            def __init__(self):
                self.calls = 0

            async def mget(self, *keys):
                self.calls += 1
                if self.calls == 1:
                    raise RedisConnectionError("stale pooled socket")
                return [None, None, b"2", None]

        flaky = FlakyOnceRedis()
        recovered_actor = await SecurityStateVerifier(lambda: flaky, lambda: "bt3:test:").verify_claims(claims)
        assert recovered_actor.uid == claims.sub and flaky.calls == 2

        with pytest.raises(AuthenticationUnavailable):
            await SecurityStateVerifier(lambda: FakeRedis([], fail=True), lambda: "bt3:test:").verify_claims(claims)

        # 8. Owner/admin check
        require_owner_or_admin(actor, claims.sub)
        with pytest.raises(InsufficientPermission):
            require_owner_or_admin(actor, uuid4())

    asyncio.run(scenario())


def test_internal_hmac_auth_and_httpx_client_retries_and_timeouts():
    secret = "test-internal-hmac-secret-value-001"
    app = FastAPI()
    register_common_errors(app)
    seen = []
    calls = {"flaky": 0, "post": 0}

    @app.get("/internal/v1/echo")
    async def echo(caller: str = require_internal_service(lambda: secret, allowed_services={"auth", "catalog"})):
        seen.append(caller)
        return {"caller": caller}

    @app.get("/internal/v1/flaky")
    async def flaky(caller: str = require_internal_service(lambda: secret)):
        calls["flaky"] += 1
        if calls["flaky"] == 1:
            from fastapi.responses import JSONResponse

            return JSONResponse({"error": "temporary"}, status_code=503)
        return {"ok": True, "caller": caller, "attempt": calls["flaky"]}

    @app.post("/internal/v1/mutate")
    async def mutate(payload: dict, caller: str = require_internal_service(lambda: secret)):
        calls["post"] += 1
        return {"caller": caller, "received": payload}

    @app.get("/internal/v1/slow")
    async def slow(caller: str = require_internal_service(lambda: secret)):
        await asyncio.sleep(0.25)
        return {"caller": caller}

    async def scenario():
        transport = httpx.ASGITransport(app=app)
        client = InternalHTTPClient(
            caller_service="auth",
            target_service="catalog",
            base_url="http://catalog-api:8000",
            internal_secret=secret,
            timeout=TimeoutProfile(connect=0.3, read=1.0),
            transport=transport,
        )
        try:
            with request_context(traceparent="00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"):
                resp = await client.get("/internal/v1/echo")
                assert resp.status_code == 200 and resp.json() == {"caller": "auth"}

                # Flaky safe GET retries once and succeeds.
                flaky_resp = await client.get("/internal/v1/flaky", retries=1)
                assert flaky_resp.status_code == 200 and flaky_resp.json()["attempt"] == 2

                # Mutating POST works with body HMAC signature and forbids safe_read_retries > 0.
                post_resp = await client.post("/internal/v1/mutate", json_body={"book": "abc"})
                assert post_resp.status_code == 200 and post_resp.json()["received"] == {"book": "abc"}
                with pytest.raises(ValueError):
                    await client.request("POST", "/internal/v1/mutate", json_body={"a": 1}, safe_read_retries=1)

                # Staged timeout raises InternalTimeoutError.
                with pytest.raises(InternalTimeoutError):
                    await client.get(
                        "/internal/v1/slow",
                        timeout=TimeoutProfile(connect=0.03, read=0.05, write=0.02),
                        retries=0,
                    )

            # Disallowed caller service gets 403.
            unauth_client = InternalHTTPClient(
                caller_service="rogue",
                target_service="catalog",
                base_url="http://catalog-api:8000",
                internal_secret=secret,
                transport=transport,
            )
            try:
                denied = await unauth_client.get("/internal/v1/echo", retries=0)
                assert denied.status_code == 403 and denied.json()["error_code"] == "insufficient_permissions"
            finally:
                await unauth_client.aclose()

            # Missing or expired/tampered headers get 401.
            async with httpx.AsyncClient(transport=transport, base_url="http://catalog-api:8000") as raw:
                assert (await raw.get("/internal/v1/echo")).status_code == 401
                stale_headers = sign_internal_request(
                    secret=secret, service_name="auth", method="GET", path="/internal/v1/echo", now=1_000_000
                )
                assert (await raw.get("/internal/v1/echo", headers=stale_headers)).status_code == 401
                tampered_headers = sign_internal_request(
                    secret=secret, service_name="auth", method="POST", path="/internal/v1/mutate", body=b'{"x":1}'
                )
                assert (
                    await raw.post("/internal/v1/mutate", headers=tampered_headers, content=b'{"x":2}')
                ).status_code == 401
        finally:
            await client.aclose()

    asyncio.run(scenario())


def test_bearer_and_role_dependencies_integrate_with_fastapi():
    priv, pub = _make_keypair()
    ring = PublicKeyRing.from_pem(pub, kid="k1")

    class OkRedis:
        async def mget(self, *keys):
            return [None, None, None, None]

    verifier = SecurityStateVerifier(lambda: OkRedis(), lambda: "bt3:")
    actor_dep = make_bearer_dependency(key_ring_provider=lambda: ring, state_verifier=verifier)
    admin_dep = make_role_checker(actor_dep, ["admin"])

    app = FastAPI()
    register_common_errors(app)

    @app.get("/admin-only")
    async def admin_only(actor=pytest.importorskip("fastapi").Depends(admin_dep)):
        return {"uid": str(actor.uid), "role": actor.role}

    async def scenario():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://localhost") as client:
            assert (await client.get("/admin-only")).status_code == 401
            user_tok = _sign_token(priv, kid="k1", role="user")
            assert (await client.get("/admin-only", headers={"Authorization": f"Bearer {user_tok}"})).status_code == 403
            admin_tok = _sign_token(priv, kid="k1", role="admin")
            ok = await client.get("/admin-only", headers={"Authorization": f"Bearer {admin_tok}"})
            assert ok.status_code == 200 and ok.json()["role"] == "admin"

    asyncio.run(scenario())
