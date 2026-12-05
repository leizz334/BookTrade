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
        "  async with httpx.AsyncClient(base_url='http://catalog-api:8000') as raw:\n"
        "    assert (await raw.get('/internal/v1/catalog/books')).status_code == 401\n"
        "  c = InternalHTTPClient(caller_service='inventory', target_service='catalog',\n"
        "      base_url='http://catalog-api:8000', internal_secret=os.environ['INTERNAL_SERVICE_SECRET'])\n"
        "  try:\n"
        "    r = await c.get('/internal/v1/catalog/books')\n"
        "    assert r.status_code == 200 and 'items' in r.json()\n"
        "  finally:\n"
        "    await c.aclose()\n"
        "asyncio.run(main())\n"
    )
    res = _run([*WSL, "docker", "exec", "booktrade-bt3-inventory-api-1", "python", "-c", code])
    assert res.returncode == 0


def test_gateway_smoke_and_dynamic_dns_recovery_on_container_recreate():
    with httpx.Client(base_url=GATEWAY_URL, timeout=5.0) as client:
        assert client.get("/api/v1/auth/openapi.json").status_code == 200
        assert client.get("/api/v1/books/openapi.json").status_code == 200
        assert client.get("/api/v1/listings/openapi.json").status_code == 200
        assert client.get("/api/v1/orders/openapi.json").status_code == 200
        assert client.get("/api/v1/books/popular").status_code == 200
        assert client.get("/api/v1/listings/").status_code == 200
        # Retired compat/trade fallback returns 404 on unknown root paths.
        assert client.get("/").status_code == 404

    # Dynamic DNS recovery when inventory-api is recreated with a new container & IP (gateway NOT restarted).
    old_id = _run([*WSL, "docker", "inspect", "-f", "{{.Id}}", "booktrade-bt3-inventory-api-1"]).stdout.strip()[:12]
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
            "inventory-api",
        ]
    )
    new_id = _run([*WSL, "docker", "inspect", "-f", "{{.Id}}", "booktrade-bt3-inventory-api-1"]).stdout.strip()[:12]
    assert new_id != old_id
    recovered = False
    with httpx.Client(base_url=GATEWAY_URL, timeout=3.0) as client:
        for _ in range(12):
            r = client.get("/api/v1/listings/")
            if r.status_code == 200 and r.headers.get("x-service-name") == "inventory":
                recovered = True
                break
            time.sleep(0.5)
    assert recovered, "Gateway did not recover after inventory-api recreate"
