"""Live Compose integration tests for BT3-M1-T2 (Auth service, Ed25519 JWT, Redis security state, fail-closed)."""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
import subprocess
import time
from uuid import uuid4

import httpx
import jwt
import pytest

ROOT = Path(__file__).resolve().parents[2]
WSL = ["wsl.exe", "-d", "Ubuntu-24.04", "-u", "root", "--exec"]
GATEWAY_URL = os.environ.get("BT3_GATEWAY_URL", "http://127.0.0.1:18180")


def _auth_service_live() -> bool:
    try:
        r = httpx.get(f"{GATEWAY_URL}/api/v1/auth/me", timeout=1.5)
        return r.status_code == 401 and r.headers.get("x-service-name") == "auth"
    except Exception:
        return False


pytestmark = pytest.mark.skipif(
    not _auth_service_live(),
    reason="booktrade-bt3 auth-api is not active behind 127.0.0.1:18180",
)


def _run(cmd: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, encoding="utf-8", errors="replace", capture_output=True, check=check)


def _pg_exec(role: str, db: str, pw_var: str, sql: str, *, check: bool = True) -> subprocess.CompletedProcess[str]:
    script = (
        f'. /home/panda/.booktrade-bt3.env && '
        f'docker exec -i -e PGPASSWORD="${pw_var}" booktrade-bt3-postgres-1 '
        f'psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -U {role} -d {db} -t -A'
    )
    return subprocess.run(
        [*WSL, "sh", "-c", script],
        input=sql,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
        check=check,
    )


def _auth_container_exec(py_code: str) -> str:
    res = _run([*WSL, "docker", "exec", "booktrade-bt3-auth-api-1", "python", "-c", py_code])
    return res.stdout.strip()


def _compose(*args: str) -> None:
    repo = _run([*WSL, "wslpath", "-a", ROOT.as_posix()]).stdout.strip()
    _run(
        [
            *WSL,
            "docker",
            "compose",
            "-p",
            "booktrade-bt3",
            "--env-file",
            "/home/panda/.booktrade-bt3.env",
            "-f",
            f"{repo}/deploy/bt3/compose.bt3.yml",
            *args,
        ]
    )


def _signup_and_verify(client: httpx.Client, *, prefix: str, role: str = "user") -> dict:
    tag = uuid4().hex[:5]
    email = f"{prefix}-{tag}@example.org"
    username = f"{prefix[:2]}{tag}"
    password = "SyntheticAuthPass123!"
    su = client.post(
        "/api/v1/auth/signup",
        json={"email": email, "username": username, "first_name": "Auth", "last_name": "User", "password": password},
    )
    assert su.status_code == 201, su.text
    assert su.headers.get("x-service-name") == "auth"
    uid = su.json()["user"]["uid"]

    # Mint real signed verification token inside auth-api (same EMAIL_TOKEN_SECRET) and call public /verify/{token}.
    verify_token = _auth_container_exec(
        f"from uuid import UUID; from services.auth.security import create_email_token; "
        f"print(create_email_token(UUID('{uid}'), 'verify'))"
    )
    vr = client.get(f"/api/v1/auth/verify/{verify_token}")
    assert vr.status_code == 200, vr.text

    if role != "user":
        _pg_exec(
            "bt3_auth",
            "auth_db",
            "BT3_AUTH_DB_PASSWORD",
            f"UPDATE users SET role = '{role}' WHERE uid = '{uid}';",
        )
    return {"uid": uid, "email": email, "username": username, "password": password}


def _cleanup_users(*uids: str) -> None:
    if not uids:
        return
    joined = ", ".join(f"'{u}'" for u in uids)
    _pg_exec(
        "bt3_auth",
        "auth_db",
        "BT3_AUTH_DB_PASSWORD",
        f"DELETE FROM outbox_events; DELETE FROM users WHERE uid IN ({joined});",
        check=False,
    )


def test_private_key_isolation_and_auth_worker_probe():
    # Only auth-api has the private signing key; all downstream services and workers do NOT.
    for container in (
        "booktrade-bt3-catalog-api-1",
        "booktrade-bt3-catalog-worker-1",
        "booktrade-bt3-inventory-api-1",
        "booktrade-bt3-inventory-worker-1",
        "booktrade-bt3-order-api-1",
        "booktrade-bt3-order-worker-1",
        "booktrade-bt3-auth-worker-1",
    ):
        res = _run(
            [*WSL, "docker", "exec", container, "test", "-e", "/run/secrets/auth_ed25519_private.pem"],
            check=False,
        )
        assert res.returncode != 0, f"{container} must NOT have private key mounted"

    # auth-worker consumption probe reports healthy state 1.0.
    probe = _run(
        [
            *WSL,
            "docker",
            "exec",
            "booktrade-bt3-auth-worker-1",
            "python",
            "-c",
            "from urllib.request import urlopen; print(urlopen('http://127.0.0.1:9102/metrics', timeout=2).read().decode())",
        ]
    ).stdout
    assert "booktrade_worker_consumption_state 1.0" in probe


def test_auth_ed25519_lifecycle_me_aggregation_and_refresh_rotation():
    created_uids: list[str] = []
    book_uid: str | None = None
    review_uid: str | None = None
    listing_uid: str | None = None
    with httpx.Client(base_url=GATEWAY_URL, timeout=5.0) as client:
        try:
            # Unverified login rejected before verify
            tag = uuid4().hex[:5]
            u_email = f"unv-{tag}@example.org"
            su0 = client.post(
                "/api/v1/auth/signup",
                json={
                    "email": u_email,
                    "username": f"uv{tag}",
                    "first_name": "Unv",
                    "last_name": "User",
                    "password": "SyntheticAuthPass123!",
                },
            )
            assert su0.status_code == 201
            unv_uid = su0.json()["user"]["uid"]
            created_uids.append(unv_uid)
            denied = client.post("/api/v1/auth/login", json={"email": u_email, "password": "SyntheticAuthPass123!"})
            assert denied.status_code == 403 and denied.json()["error_code"] == "account_not_verified"

            # Verify zero dual-write into compat_db.users
            compat_count = _pg_exec(
                "bt3_compat",
                "compat_db",
                "BT3_COMPAT_DB_PASSWORD",
                f"SELECT count(*) FROM users WHERE uid = '{unv_uid}';",
            ).stdout.strip()
            assert compat_count == "0"

            # Full verified user lifecycle
            acct = _signup_and_verify(client, prefix="me")
            created_uids.append(acct["uid"])
            login_resp = client.post("/api/v1/auth/login", json={"email": acct["email"], "password": acct["password"]})
            assert login_resp.status_code == 200 and login_resp.headers.get("cache-control") == "no-store"
            tokens = login_resp.json()
            access, refresh = tokens["access_token"], tokens["refresh_token"]

            # Inspect Ed25519 header and V2 + frontend-compat claims
            header = jwt.get_unverified_header(access)
            claims = jwt.decode(access, options={"verify_signature": False})
            assert header["alg"] == "EdDSA" and header["kid"]
            assert claims["role"] == "user" and claims["is_verified"] is True and claims["cred_ver"] == 1
            assert claims["user"]["role"] == "user"
            assert 60 <= claims["exp"] - claims["iat"] <= 900

            # Wrong token types rejected
            assert client.get("/api/v1/auth/me", headers={"Authorization": f"Bearer {refresh}"}).status_code == 401
            assert client.post("/api/v1/auth/refresh_token", headers={"Authorization": f"Bearer {access}"}).status_code == 401

            # Create book & review via gateway using Ed25519 access token
            b_resp = client.post(
                "/api/v1/books/",
                headers={"Authorization": f"Bearer {access}"},
                json={
                    "title": f"Auth Me Book {tag}",
                    "author": "Author",
                    "publisher": "Pub",
                    "published_date": "2024-06-01",
                    "page_count": 180,
                    "language": "en",
                },
            )
            assert b_resp.status_code == 201 and b_resp.headers.get("x-service-name") == "catalog", b_resp.text
            book_uid = b_resp.json()["uid"]

            r_resp = client.post(
                f"/api/v1/reviews/book/{book_uid}",
                headers={"Authorization": f"Bearer {access}"},
                json={"rating": 5, "review_text": "Great book for /auth/me aggregation"},
            )
            assert r_resp.status_code == 200, r_resp.text
            review_uid = r_resp.json()["uid"]

            # /auth/me aggregates books & reviews via stable internal /internal/v1/catalog/users/{uid}/contributions
            me = client.get("/api/v1/auth/me", headers={"Authorization": f"Bearer {access}"})
            assert me.status_code == 200, me.text
            assert me.headers.get("x-service-name") == "auth"
            me_json = me.json()
            assert me_json["uid"] == acct["uid"]
            assert [b["uid"] for b in me_json["books"]] == [book_uid]
            assert [r["uid"] for r in me_json["reviews"]] == [review_uid]

            # Create listing in compat-api -> pulls seller_projection from Auth internal status endpoint
            l_resp = client.post(
                "/api/v1/listings/",
                headers={"Authorization": f"Bearer {access}"},
                json={"book_uid": book_uid, "price_cents": 1999, "stock": 3},
            )
            assert l_resp.status_code == 201, l_resp.text
            listing_uid = l_resp.json()["uid"]
            l_pub = client.get(f"/api/v1/listings/{listing_uid}", params={"include_context": True})
            assert l_pub.status_code == 200 and l_pub.json()["seller_username"] == acct["username"]

            # Concurrent refresh rotation: exactly one 200 and one 401
            async def race_refresh():
                async with httpx.AsyncClient(base_url=GATEWAY_URL, timeout=5.0) as ac:
                    return await asyncio.gather(
                        ac.post("/api/v1/auth/refresh_token", headers={"Authorization": f"Bearer {refresh}"}),
                        ac.post("/api/v1/auth/refresh_token", headers={"Authorization": f"Bearer {refresh}"}),
                    )

            r_results = asyncio.run(race_refresh())
            assert sorted(r.status_code for r in r_results) == [200, 401]
            rotated = next(r.json() for r in r_results if r.status_code == 200)
            assert rotated["refresh_token"] != refresh
            assert client.post("/api/v1/auth/refresh_token", headers={"Authorization": f"Bearer {refresh}"}).status_code == 401
        finally:
            if listing_uid:
                _pg_exec("bt3_inventory", "inventory_db", "BT3_INVENTORY_DB_PASSWORD", f"DELETE FROM listings WHERE uid = '{listing_uid}';", check=False)
            if book_uid:
                _pg_exec("bt3_inventory", "inventory_db", "BT3_INVENTORY_DB_PASSWORD", f"DELETE FROM book_catalog_projection WHERE book_uid = '{book_uid}';", check=False)
                _pg_exec("bt3_catalog", "catalog_db", "BT3_CATALOG_DB_PASSWORD", f"DELETE FROM books WHERE uid = '{book_uid}';", check=False)
            for uid in created_uids:
                _pg_exec("bt3_inventory", "inventory_db", "BT3_INVENTORY_DB_PASSWORD", f"DELETE FROM seller_projection WHERE user_uid = '{uid}';", check=False)
            _cleanup_users(*created_uids)


def test_security_revocations_password_logout_role_change_and_ban():
    created_uids: list[str] = []
    with httpx.Client(base_url=GATEWAY_URL, timeout=5.0) as client:
        try:
            admin = _signup_and_verify(client, prefix="ad", role="admin")
            user = _signup_and_verify(client, prefix="us", role="user")
            created_uids.extend([admin["uid"], user["uid"]])

            admin_tok = client.post("/api/v1/auth/login", json={"email": admin["email"], "password": admin["password"]}).json()["access_token"]
            login1 = client.post("/api/v1/auth/login", json={"email": user["email"], "password": user["password"]}).json()
            acc1, ref1 = login1["access_token"], login1["refresh_token"]

            # 1. Logout immediately revokes access & refresh across Auth and downstream (favorites)
            assert client.get("/api/v1/favorites/", headers={"Authorization": f"Bearer {acc1}"}).status_code == 200
            assert client.post("/api/v1/auth/logout", headers={"Authorization": f"Bearer {acc1}"}).status_code == 200
            assert client.get("/api/v1/auth/me", headers={"Authorization": f"Bearer {acc1}"}).status_code == 401
            assert client.get("/api/v1/favorites/", headers={"Authorization": f"Bearer {acc1}"}).status_code == 401
            assert client.post("/api/v1/auth/refresh_token", headers={"Authorization": f"Bearer {ref1}"}).status_code == 401

            # 2. Password reset increments security_version and revokes all prior tokens immediately
            login2 = client.post("/api/v1/auth/login", json={"email": user["email"], "password": user["password"]}).json()
            acc2, ref2 = login2["access_token"], login2["refresh_token"]
            reset_tok = _auth_container_exec(
                "import asyncio\n"
                "from uuid import UUID\n"
                "from services.auth.db import get_session_factory\n"
                "from services.auth.models import AuthUser\n"
                "from services.auth.security import create_password_reset_token\n"
                "async def run():\n"
                "  async with get_session_factory()() as s:\n"
                f"    u = await s.get(AuthUser, UUID('{user['uid']}'))\n"
                "    print(create_password_reset_token(u))\n"
                "asyncio.run(run())\n"
            )
            new_pw = "BrandNewSyntheticPass456!"
            rc = client.post(
                f"/api/v1/auth/password-reset-confirm/{reset_tok}",
                json={"new_password": new_pw, "confirm_new_password": new_pw},
            )
            assert rc.status_code == 200, rc.text
            # Replay rejected
            assert (
                client.post(
                    f"/api/v1/auth/password-reset-confirm/{reset_tok}",
                    json={"new_password": new_pw, "confirm_new_password": new_pw},
                ).status_code
                == 400
            )
            # Old password rejected, old tokens immediately revoked across Auth & downstream
            assert client.post("/api/v1/auth/login", json={"email": user["email"], "password": user["password"]}).status_code == 401
            assert client.get("/api/v1/auth/me", headers={"Authorization": f"Bearer {acc2}"}).status_code == 401
            assert client.get("/api/v1/favorites/", headers={"Authorization": f"Bearer {acc2}"}).status_code == 401
            assert client.post("/api/v1/auth/refresh_token", headers={"Authorization": f"Bearer {ref2}"}).status_code == 401

            # 3. Role change immediately invalidates stale role token via user_ver bump
            login3 = client.post("/api/v1/auth/login", json={"email": user["email"], "password": new_pw}).json()
            acc3 = login3["access_token"]
            assert client.get("/api/v1/favorites/", headers={"Authorization": f"Bearer {acc3}"}).status_code == 200
            demote = client.patch(
                f"/api/v1/auth/users/{user['uid']}/security",
                headers={"Authorization": f"Bearer {admin_tok}"},
                json={"role": "viewer"},
            )
            assert demote.status_code == 200 and demote.json()["role"] == "viewer"
            # Stale user-role token immediately rejected across Auth and downstream!
            assert client.get("/api/v1/favorites/", headers={"Authorization": f"Bearer {acc3}"}).status_code == 401
            assert client.get("/api/v1/auth/me", headers={"Authorization": f"Bearer {acc3}"}).status_code == 401
            # Re-login receives viewer role -> 403 insufficient_permissions on user routes
            login4 = client.post("/api/v1/auth/login", json={"email": user["email"], "password": new_pw}).json()
            acc4 = login4["access_token"]
            assert client.get("/api/v1/favorites/", headers={"Authorization": f"Bearer {acc4}"}).status_code == 403
            assert client.get("/api/v1/auth/me", headers={"Authorization": f"Bearer {acc4}"}).status_code == 403

            # Restore to user role, login again, then test BAN (is_active=false)
            assert (
                client.patch(
                    f"/api/v1/auth/users/{user['uid']}/security",
                    headers={"Authorization": f"Bearer {admin_tok}"},
                    json={"role": "user"},
                ).status_code
                == 200
            )
            login5 = client.post("/api/v1/auth/login", json={"email": user["email"], "password": new_pw}).json()
            acc5, ref5 = login5["access_token"], login5["refresh_token"]
            assert client.get("/api/v1/favorites/", headers={"Authorization": f"Bearer {acc5}"}).status_code == 200

            # 4. Account ban immediately blocks existing tokens, login, and refresh
            ban = client.patch(
                f"/api/v1/auth/users/{user['uid']}/security",
                headers={"Authorization": f"Bearer {admin_tok}"},
                json={"is_active": False},
            )
            assert ban.status_code == 200 and ban.json()["is_active"] is False
            down_banned = client.get("/api/v1/favorites/", headers={"Authorization": f"Bearer {acc5}"})
            assert down_banned.status_code == 403 and down_banned.json()["error_code"] == "account_disabled"
            auth_banned = client.get("/api/v1/auth/me", headers={"Authorization": f"Bearer {acc5}"})
            assert auth_banned.status_code == 403 and auth_banned.json()["error_code"] == "account_disabled"
            login_banned = client.post("/api/v1/auth/login", json={"email": user["email"], "password": new_pw})
            assert login_banned.status_code == 403 and login_banned.json()["error_code"] == "account_disabled"
            ref_banned = client.post("/api/v1/auth/refresh_token", headers={"Authorization": f"Bearer {ref5}"})
            assert ref_banned.status_code == 403 and ref_banned.json()["error_code"] == "account_disabled"
        finally:
            _cleanup_users(*created_uids)


def test_zero_auth_rpc_when_auth_stopped_and_redis_critical_fail_closed():
    created_uids: list[str] = []
    with httpx.Client(base_url=GATEWAY_URL, timeout=5.0) as client:
        try:
            acct = _signup_and_verify(client, prefix="fc")
            created_uids.append(acct["uid"])
            access = client.post("/api/v1/auth/login", json={"email": acct["email"], "password": acct["password"]}).json()["access_token"]

            # 1. Stop auth-api: public AND standard authenticated downstream requests MUST still succeed (zero Auth RPC!).
            _compose("stop", "auth-api")
            try:
                assert client.get("/api/v1/books/").status_code == 200
                fav_ok = client.get("/api/v1/favorites/", headers={"Authorization": f"Bearer {access}"})
                assert fav_ok.status_code == 200, f"Downstream should verify locally without Auth RPC: {fav_ok.text}"
            finally:
                _compose("up", "-d", "--wait", "auth-api")

            # Wait briefly for Nginx dynamic DNS to re-resolve auth-api
            for _ in range(10):
                if client.get("/api/v1/auth/me", headers={"Authorization": f"Bearer {access}"}).status_code == 200:
                    break
                time.sleep(0.5)

            # 2. Stop redis-critical: protected routes MUST fail closed with 503 authentication_unavailable!
            _compose("stop", "redis-critical")
            try:
                auth_fc = client.get("/api/v1/auth/me", headers={"Authorization": f"Bearer {access}"})
                assert auth_fc.status_code == 503 and auth_fc.json()["error_code"] == "authentication_unavailable"
                down_fc = client.get("/api/v1/favorites/", headers={"Authorization": f"Bearer {access}"})
                assert down_fc.status_code == 503 and down_fc.json()["error_code"] == "authentication_unavailable"
                # Public unauthenticated catalog stays up!
                assert client.get("/api/v1/books/").status_code == 200
            finally:
                _compose("up", "-d", "--wait", "redis-critical")

            # Recover and verify protected endpoints return 200 again
            recovered = False
            for _ in range(15):
                r1 = client.get("/api/v1/auth/me", headers={"Authorization": f"Bearer {access}"})
                r2 = client.get("/api/v1/favorites/", headers={"Authorization": f"Bearer {access}"})
                if r1.status_code == 200 and r2.status_code == 200:
                    recovered = True
                    break
                time.sleep(0.5)
            assert recovered, "Auth/downstream did not recover after redis-critical restart"

            # Wait for auth-worker health probe to return healthy so subsequent suite tests see a clean stack
            worker_healthy = False
            for _ in range(70):
                st = _run(
                    [*WSL, "docker", "inspect", "-f", "{{.State.Health.Status}}", "booktrade-bt3-auth-worker-1"],
                    check=False,
                ).stdout.strip()
                if st == "healthy":
                    worker_healthy = True
                    break
                time.sleep(0.5)
            assert worker_healthy, "auth-worker did not recover healthy status after redis-critical restart"
        finally:
            _cleanup_users(*created_uids)
