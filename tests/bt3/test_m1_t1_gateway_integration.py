"""Live Compose integration tests for BT3-M1-T1 (gateway, DB isolation, internal HTTPX, dynamic DNS)."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import time
from uuid import uuid4

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[2]
WSL = ["wsl.exe", "-d", "Ubuntu-24.04", "-u", "root", "--exec"]
GATEWAY_URL = os.environ.get("BT3_GATEWAY_URL", "http://127.0.0.1:18180")


def _gateway_live() -> bool:
    try:
        r = httpx.get(f"{GATEWAY_URL}/health/live", timeout=1.0)
        return r.status_code == 200 and r.json().get("service") == "gateway"
    except Exception:
        return False


pytestmark = pytest.mark.skipif(
    not _gateway_live(),
    reason="booktrade-bt3 gateway is not running on 127.0.0.1:18180",
)


def _run(cmd: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, encoding="utf-8", errors="replace", capture_output=True, check=check)


def _pg_exec(role: str, db: str, pw_var: str, sql: str, *, check: bool = True) -> subprocess.CompletedProcess[str]:
    script = (
        f'. /home/panda/.booktrade-bt3.env && '
        f'docker exec -i -e PGPASSWORD="${pw_var}" booktrade-bt3-postgres-1 '
        f'psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -U {role} -d {db}'
    )
    return subprocess.run(
        [*WSL, "sh", "-c", script],
        input=sql,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
        check=check,
    )


def test_postgres_enforces_cross_database_isolation():
    pairs = [
        ("bt3_auth", "compat_db", "BT3_AUTH_DB_PASSWORD"),
        ("bt3_auth", "catalog_db", "BT3_AUTH_DB_PASSWORD"),
        ("bt3_catalog", "auth_db", "BT3_CATALOG_DB_PASSWORD"),
        ("bt3_catalog", "compat_db", "BT3_CATALOG_DB_PASSWORD"),
        ("bt3_compat", "auth_db", "BT3_COMPAT_DB_PASSWORD"),
        ("bt3_compat", "catalog_db", "BT3_COMPAT_DB_PASSWORD"),
    ]
    for role, db, pw_var in pairs:
        res = _pg_exec(role, db, pw_var, "SELECT 1;", check=False)
        assert res.returncode != 0
        assert "permission denied for database" in res.stderr, (role, db, res.stderr)


def test_gateway_blocks_internal_and_metrics_and_strips_spoofed_headers():
    with httpx.Client(base_url=GATEWAY_URL, timeout=5.0) as client:
        assert client.get("/health/live").status_code == 200
        assert client.get("/health/ready").status_code == 200
        for blocked in ("/metrics", "/internal", "/internal/health/ready", "/internal/v1/compat/ping"):
            assert client.get(blocked).status_code == 404

        req_id = str(uuid4())
        resp = client.get(
            "/api/v1/books/",
            headers={
                "X-Request-ID": req_id,
                "X-Internal-Service": "auth",
                "X-Internal-Token": "spoofed-token",
                "X-Internal-Timestamp": "9999999999",
                "X-Internal-Signature": "deadbeef",
            },
        )
        assert resp.status_code == 200
        assert resp.headers.get("x-request-id") == req_id
        service = resp.headers.get("x-service-name")
        assert service in {"compat", "catalog"}
        container = f"booktrade-bt3-{service}-api-1"
        res_logs = _run([*WSL, "docker", "logs", "--tail", "80", container])
        logs = (res_logs.stdout or "") + "\n" + (res_logs.stderr or "")
        matched = [json.loads(line) for line in logs.splitlines() if req_id in line and line.startswith("{")]
        assert matched, f"Request ID {req_id} not found in {container} logs"
        assert matched[-1]["internal_headers_seen"] is False


def test_internal_httpx_client_works_on_private_network():
    code = (
        "import asyncio, os, httpx\n"
        "from bt_common.http_client import InternalHTTPClient\n"
        "async def main():\n"
        "  async with httpx.AsyncClient(base_url='http://compat-api:8000') as raw:\n"
        "    assert (await raw.get('/internal/v1/compat/ping')).status_code == 401\n"
        "  c = InternalHTTPClient(caller_service='auth', target_service='compat',\n"
        "      base_url='http://compat-api:8000', internal_secret=os.environ['INTERNAL_SERVICE_SECRET'])\n"
        "  try:\n"
        "    r = await c.get('/internal/v1/compat/ping')\n"
        "    assert r.status_code == 200 and r.json() == {'status': 'ok', 'service': 'compat', 'caller': 'auth'}\n"
        "  finally:\n"
        "    await c.aclose()\n"
        "asyncio.run(main())\n"
    )
    res = _run([*WSL, "docker", "exec", "booktrade-bt3-compat-api-1", "python", "-c", code])
    assert res.returncode == 0


def test_gateway_smoke_and_dynamic_dns_recovery_on_container_recreate():
    with httpx.Client(base_url=GATEWAY_URL, timeout=5.0) as client:
        assert client.get("/api/v1/openapi.json").status_code == 200
        assert client.get("/api/v1/books/popular").status_code == 200
        assert client.get("/api/v1/listings/").status_code == 200

        # End-to-end compat smoke only while compat still serves auth (M1-T1)
        svc = client.get("/api/v1/auth/me").headers.get("x-service-name")
        if svc == "compat":
            tag = uuid4().hex[:6]
            pw = "SyntheticT1Pass123!"
            buyer_email = f"t1b-{tag}@example.org"
            seller_email = f"t1s-{tag}@example.org"
            r1 = client.post(
                "/api/v1/auth/signup",
                json={"email": buyer_email, "username": f"b{tag}", "first_name": "B", "last_name": "T", "password": pw},
            )
            r2 = client.post(
                "/api/v1/auth/signup",
                json={"email": seller_email, "username": f"s{tag}", "first_name": "S", "last_name": "T", "password": pw},
            )
            assert r1.status_code == 201 and r2.status_code == 201
            b_uid, s_uid = r1.json()["user"]["uid"], r2.json()["user"]["uid"]
            book_uid = listing_uid = None
            try:
                _pg_exec(
                    "bt3_compat",
                    "compat_db",
                    "BT3_COMPAT_DB_PASSWORD",
                    f"UPDATE users SET is_verified = true WHERE uid IN ('{b_uid}', '{s_uid}');",
                )
                b_tok = client.post("/api/v1/auth/login", json={"email": buyer_email, "password": pw}).json()["access_token"]
                s_tok = client.post("/api/v1/auth/login", json={"email": seller_email, "password": pw}).json()["access_token"]
                assert client.get("/api/v1/auth/me", headers={"Authorization": f"Bearer {b_tok}"}).status_code == 200
                book_r = client.post(
                    "/api/v1/books/",
                    headers={"Authorization": f"Bearer {s_tok}"},
                    json={
                        "title": f"T1 Book {tag}",
                        "author": "Author",
                        "publisher": "Pub",
                        "published_date": "2024-05-01",
                        "page_count": 150,
                        "language": "en",
                    },
                )
                assert book_r.status_code == 201
                book_uid = book_r.json()["uid"]
                list_r = client.post(
                    "/api/v1/listings/",
                    headers={"Authorization": f"Bearer {s_tok}"},
                    json={"book_uid": book_uid, "price_cents": 2500, "stock": 5},
                )
                assert list_r.status_code == 201
                listing_uid = list_r.json()["uid"]
                idem = f"t1-idem-{tag}"
                o1 = client.post(
                    "/api/v1/orders/",
                    headers={"Authorization": f"Bearer {b_tok}", "Idempotency-Key": idem},
                    json={"listing_uid": listing_uid, "quantity": 2},
                )
                assert o1.status_code == 201 and o1.json()["status"] == "PENDING_PAYMENT"
                o2 = client.post(
                    "/api/v1/orders/",
                    headers={"Authorization": f"Bearer {b_tok}", "Idempotency-Key": idem},
                    json={"listing_uid": listing_uid, "quantity": 2},
                )
                assert o2.status_code == 200 and o2.json()["uid"] == o1.json()["uid"]
                c_res = client.post(
                    f"/api/v1/orders/{o1.json()['uid']}/cancel",
                    headers={"Authorization": f"Bearer {b_tok}"},
                )
                assert c_res.status_code == 200 and c_res.json()["status"] == "CANCELLED"
                assert client.get(f"/api/v1/listings/{listing_uid}").json()["stock"] == 5
            finally:
                cleanup = [f"DELETE FROM orders WHERE buyer_uid = '{b_uid}';"]
                if listing_uid:
                    cleanup.append(f"DELETE FROM listings WHERE uid = '{listing_uid}';")
                if book_uid:
                    cleanup.append(f"DELETE FROM books WHERE uid = '{book_uid}';")
                cleanup.append("DELETE FROM outbox_events;")
                cleanup.append(f"DELETE FROM users WHERE uid IN ('{b_uid}', '{s_uid}');")
                _pg_exec("bt3_compat", "compat_db", "BT3_COMPAT_DB_PASSWORD", "\n".join(cleanup), check=False)

    # Dynamic DNS recovery when compat-api is recreated with a new container & IP (gateway NOT restarted).
    old_id = _run([*WSL, "docker", "inspect", "-f", "{{.Id}}", "booktrade-bt3-compat-api-1"]).stdout.strip()[:12]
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
            "up",
            "-d",
            "--force-recreate",
            "--no-deps",
            "--wait",
            "compat-api",
        ]
    )
    new_id = _run([*WSL, "docker", "inspect", "-f", "{{.Id}}", "booktrade-bt3-compat-api-1"]).stdout.strip()[:12]
    assert new_id != old_id
    recovered = False
    with httpx.Client(base_url=GATEWAY_URL, timeout=3.0) as client:
        for _ in range(12):
            r = client.get("/api/v1/listings/")
            if r.status_code == 200:
                recovered = True
                break
            time.sleep(0.5)
    assert recovered, "Gateway did not recover after compat-api recreate"
