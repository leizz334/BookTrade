"""BT3-M5-T1 verification: HTTPX governance (timeouts, bounded retries, 3-state circuit breaker,
concurrency bulkhead), graceful shutdown, gateway vs service-level readiness, and worker resource budgets.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
import subprocess
import sys
import time

LIBS_DIR = str(Path(__file__).resolve().parents[2] / "libs")
if LIBS_DIR not in sys.path:
    sys.path.insert(0, LIBS_DIR)

from fastapi import FastAPI  # noqa: E402
from fastapi.responses import JSONResponse  # noqa: E402
import httpx  # noqa: E402
import pytest  # noqa: E402

from bt_common.http_client import (  # noqa: E402
    InternalBulkheadError,
    InternalCircuitOpenError,
    InternalClientError,
    InternalHTTPClient,
    InternalTimeoutError,
    TimeoutProfile,
)
from bt_common.internal_auth import require_internal_service  # noqa: E402
from bt_common.resilience import (  # noqa: E402
    BulkheadConfig,
    CircuitBreaker,
    CircuitBreakerConfig,
    CircuitState,
)
from bt_common.telemetry import request_context  # noqa: E402

GATEWAY_URL = "http://127.0.0.1:18180"
WSL_PREFIX = ["wsl.exe", "-d", "Ubuntu-24.04", "-u", "root", "--exec"]


def _wsl(*args: str, timeout: float = 30.0) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [*WSL_PREFIX, *args],
        text=True,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
        timeout=timeout,
        check=True,
    )


def _docker_running(name: str) -> bool:
    try:
        res = _wsl("docker", "inspect", "-f", "{{.State.Running}}", name, timeout=8.0)
        return res.stdout.strip() == "true"
    except Exception:
        return False


def _live_stack_ready() -> bool:
    try:
        with httpx.Client(trust_env=False, timeout=2.0) as c:
            r = c.get(f"{GATEWAY_URL}/health/ready")
            return r.status_code == 200
    except Exception:
        return False


def _wait_url_status(url: str, expected: int, *, timeout: float = 25.0) -> httpx.Response:
    deadline = time.monotonic() + timeout
    last_err: Exception | None = None
    with httpx.Client(trust_env=False, timeout=2.5) as c:
        while time.monotonic() < deadline:
            try:
                r = c.get(url)
                if r.status_code == expected:
                    return r
            except Exception as exc:
                last_err = exc
            time.sleep(0.5)
    raise AssertionError(f"URL {url} did not reach HTTP {expected} within {timeout}s (last_err={last_err})")


# ---------------------------------------------------------------------------
# 1. Deterministic Unit Tests: Timeouts, Bounded Retries, 3-State Breaker, Bulkhead
# ---------------------------------------------------------------------------


def test_http_client_governance_circuit_breaker_and_4xx_immunity():
    """Verify CLOSED -> OPEN -> HALF_OPEN -> CLOSED transitions, 4xx immunity, and retry capping."""
    secret = "m5-t1-governance-secret"
    app = FastAPI()
    state = {"mode": "ok", "calls": 0, "idempotent_post_calls": 0}

    @app.get("/internal/v1/probe")
    async def probe(caller: str = require_internal_service(lambda: secret)):
        state["calls"] += 1
        if state["mode"] == "409":
            return JSONResponse({"error_code": "INSUFFICIENT_STOCK"}, status_code=409)
        if state["mode"] == "404":
            return JSONResponse({"error_code": "LISTING_NOT_FOUND"}, status_code=404)
        if state["mode"] == "503":
            return JSONResponse({"error": "upstream_down"}, status_code=503)
        if state["mode"] == "slow":
            await asyncio.sleep(0.35)
            return {"ok": True}
        return {"ok": True, "caller": caller}

    @app.post("/internal/v1/idempotent-barrier")
    async def barrier(payload: dict, caller: str = require_internal_service(lambda: secret)):
        state["idempotent_post_calls"] += 1
        if state["idempotent_post_calls"] == 1:
            return JSONResponse({"error": "transient"}, status_code=503)
        return {"ok": True, "version": payload["catalog_version"], "attempts": state["idempotent_post_calls"]}

    now = [100.0]

    def fake_clock() -> float:
        return now[0]

    async def scenario():
        cb = CircuitBreaker(
            caller_service="order",
            target_service="inventory",
            config=CircuitBreakerConfig(
                failure_threshold=3,
                recovery_timeout=5.0,
                half_open_max_calls=2,
                success_threshold=2,
            ),
            clock=fake_clock,
        )
        client = InternalHTTPClient(
            caller_service="order",
            target_service="inventory",
            base_url="http://inventory-api:8000",
            internal_secret=secret,
            timeout=TimeoutProfile(connect=0.1, read=0.15, write=0.1, pool=0.1, total=0.25),
            circuit_breaker=cb,
            bulkhead=BulkheadConfig(max_concurrent=4, acquire_timeout=0.05),
            retry_backoff_base=0.01,
            retry_max_backoff=0.03,
            transport=httpx.ASGITransport(app=app),
        )
        try:
            # 1) 4xx business rejections (404 / 409) MUST NEVER trip the circuit breaker or retry.
            state["mode"] = "409"
            for _ in range(6):
                resp = await client.get("/internal/v1/probe", retries=2)
                assert resp.status_code == 409
            assert state["calls"] == 6, "4xx responses must not be retried"
            assert cb.state == CircuitState.CLOSED

            state["mode"] = "404"
            for _ in range(4):
                resp = await client.get("/internal/v1/probe", retries=1)
                assert resp.status_code == 404
            assert cb.state == CircuitState.CLOSED

            # 2) Non-idempotent POST forbids automatic retries; explicitly idempotent POST allows bounded retry.
            with pytest.raises(ValueError):
                await client.post("/internal/v1/idempotent-barrier", json_body={"catalog_version": 1}, retries=1)
            r_idem = await client.post(
                "/internal/v1/idempotent-barrier",
                json_body={"catalog_version": 2},
                idempotent=True,
                retries=5,  # capped at MAX_BOUNDED_RETRIES=2
            )
            assert r_idem.status_code == 200 and r_idem.json()["attempts"] == 2

            # 3) Explicit overall timeout budget aborts slow calls and counts toward breaker failures.
            state["mode"] = "slow"
            with pytest.raises(InternalTimeoutError) as exc_info:
                await client.get(
                    "/internal/v1/probe",
                    timeout=TimeoutProfile(connect=0.05, read=0.1, write=0.05, total=0.12),
                    retries=0,
                )
            assert isinstance(exc_info.value, InternalClientError)

            # 4) Two more 503 failures reach failure_threshold=3 -> circuit transitions CLOSED -> OPEN.
            state["mode"] = "503"
            calls_before = state["calls"]
            r1 = await client.get("/internal/v1/probe", retries=99)  # capped at 2 retries -> 3 attempts total
            assert r1.status_code == 503
            assert state["calls"] - calls_before == 3, "Retries must be strictly capped at MAX_BOUNDED_RETRIES=2"
            assert cb.state == CircuitState.CLOSED  # 2 logical failures so far (1 timeout + 1 503)

            r2 = await client.get("/internal/v1/probe", retries=0)
            assert r2.status_code == 503
            assert cb.state == CircuitState.OPEN

            # 5) While OPEN, calls fail fast with InternalCircuitOpenError (subclass of InternalClientError)
            # and send ZERO requests downstream.
            calls_when_open = state["calls"]
            t0 = time.perf_counter()
            with pytest.raises(InternalCircuitOpenError) as cb_exc:
                await client.post("/internal/v1/idempotent-barrier", json_body={"catalog_version": 3})
            assert isinstance(cb_exc.value, InternalClientError)
            assert (time.perf_counter() - t0) < 0.05
            assert state["calls"] == calls_when_open

            # 6) Advance clock past recovery_timeout -> HALF_OPEN; a failed probe immediately re-opens.
            now[0] += 5.1
            assert cb.state == CircuitState.HALF_OPEN
            r_probe_fail = await client.get("/internal/v1/probe", retries=2)  # retries disabled in HALF_OPEN
            assert r_probe_fail.status_code == 503
            assert state["calls"] == calls_when_open + 1, "HALF_OPEN probe must not amplify retries"
            assert cb.state == CircuitState.OPEN

            # 7) Advance clock again -> HALF_OPEN; 2 consecutive healthy replies restore CLOSED.
            now[0] += 5.1
            state["mode"] = "ok"
            with request_context():
                assert (await client.get("/internal/v1/probe", retries=0)).status_code == 200
                assert cb.state == CircuitState.HALF_OPEN
                assert (await client.get("/internal/v1/probe", retries=0)).status_code == 200
                assert cb.state == CircuitState.CLOSED
        finally:
            await client.aclose()

    asyncio.run(scenario())


def test_http_client_concurrency_bulkhead_isolates_slow_upstream():
    """Bulkhead sheds excess concurrent calls fast without tripping the circuit breaker."""
    secret = "m5-t1-bulkhead-secret"
    app = FastAPI()
    gate = asyncio.Event()
    entered = 0

    @app.get("/internal/v1/hold")
    async def hold(caller: str = require_internal_service(lambda: secret)):
        nonlocal entered
        entered += 1
        await gate.wait()
        return {"ok": True}

    async def scenario():
        client = InternalHTTPClient(
            caller_service="auth",
            target_service="catalog",
            base_url="http://catalog-api:8000",
            internal_secret=secret,
            timeout=TimeoutProfile(connect=0.2, read=2.0, write=0.2, total=2.5),
            circuit_breaker=CircuitBreakerConfig(failure_threshold=2, recovery_timeout=10.0),
            bulkhead=BulkheadConfig(max_concurrent=2, acquire_timeout=0.05),
            transport=httpx.ASGITransport(app=app),
        )
        try:
            t1 = asyncio.create_task(client.get("/internal/v1/hold", retries=0))
            t2 = asyncio.create_task(client.get("/internal/v1/hold", retries=0))
            while entered < 2:
                await asyncio.sleep(0.01)
            assert client.bulkhead.inflight == 2

            # 3rd and 4th concurrent callers shed immediately with InternalBulkheadError.
            t0 = time.perf_counter()
            with pytest.raises(InternalBulkheadError) as bh_exc:
                await client.get("/internal/v1/hold", retries=0)
            assert isinstance(bh_exc.value, InternalClientError)
            assert (time.perf_counter() - t0) < 0.3
            assert client.circuit_breaker.state == CircuitState.CLOSED, "Bulkhead shedding must not poison breaker"

            gate.set()
            r1, r2 = await asyncio.gather(t1, t2)
            assert r1.status_code == 200 and r2.status_code == 200
            assert client.bulkhead.inflight == 0
        finally:
            await client.aclose()

    asyncio.run(scenario())


# ---------------------------------------------------------------------------
# 2. Live 4-Service Integration: Readiness Isolation, Graceful Shutdown, Resource Budget
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not _live_stack_ready(), reason="Live BT3 stack on :18180 not running")
def test_live_gateway_vs_service_readiness_and_controlled_degradation():
    """Verify gateway /health/ready stays isolated while /health/services/*/ready reflects actual downstream health."""
    with httpx.Client(trust_env=False, timeout=3.0) as c:
        gw = c.get(f"{GATEWAY_URL}/health/ready")
        assert gw.status_code == 200
        gw_body = gw.json()
        assert gw_body["status"] == "ready" and gw_body["service"] == "gateway"
        assert gw_body.get("scope") == "gateway_only"

        for svc in ("auth", "catalog", "inventory", "order"):
            r = c.get(f"{GATEWAY_URL}/health/services/{svc}/ready")
            assert r.status_code == 200, f"{svc} ready probe failed: {r.status_code} {r.text}"
            assert r.json() == {"status": "ready", "service": svc}

        # Stop catalog-api: gateway /health/ready stays 200 (gateway_only),
        # other 3 services stay 200, while /health/services/catalog/ready immediately reports 502/503!
        _wsl("docker", "stop", "booktrade-bt3-catalog-api-1", timeout=30.0)
        try:
            assert c.get(f"{GATEWAY_URL}/health/ready").status_code == 200
            for healthy_svc in ("auth", "inventory", "order"):
                assert c.get(f"{GATEWAY_URL}/health/services/{healthy_svc}/ready").status_code == 200
            cat_probe = c.get(f"{GATEWAY_URL}/health/services/catalog/ready", timeout=4.0)
            assert cat_probe.status_code in (502, 503, 504), (
                f"Expected degraded catalog probe, got {cat_probe.status_code}"
            )
        finally:
            _wsl("docker", "start", "booktrade-bt3-catalog-api-1", timeout=30.0)
            _wait_url_status(f"{GATEWAY_URL}/health/services/catalog/ready", 200, timeout=30.0)


@pytest.mark.skipif(not _live_stack_ready(), reason="Live BT3 stack on :18180 not running")
def test_live_workers_graceful_shutdown_and_resource_budgets():
    """Verify SIGTERM graceful drain (exit code 0, force_cancelled=0) on workers and WSL2 resource budgets."""
    workers = [
        ("booktrade-bt3-auth-worker-1", "auth.worker.stopped"),
        ("booktrade-bt3-catalog-worker-1", "catalog.worker.stopped"),
        ("booktrade-bt3-inventory-worker-1", "inventory.worker.stopped"),
        ("booktrade-bt3-order-worker-1", "order.worker.stopped"),
    ]
    for container, stopped_event in workers:
        assert _docker_running(container), f"{container} must be running"
        # Graceful SIGTERM via docker stop -t 20; check exit code == 0 and clean drain log!
        since = _wsl("date", "-u", "+%Y-%m-%dT%H:%M:%SZ").stdout.strip()
        _wsl("docker", "stop", "-t", "20", container, timeout=30.0)
        try:
            exit_code = int(_wsl("docker", "inspect", "-f", "{{.State.ExitCode}}", container).stdout.strip())
            oom = _wsl("docker", "inspect", "-f", "{{.State.OOMKilled}}", container).stdout.strip()
            log_proc = _wsl("docker", "logs", "--since", since, container)
            logs = (log_proc.stdout or "") + (log_proc.stderr or "")
            assert oom == "false", f"{container} was OOMKilled"
            assert exit_code == 0, f"{container} did not exit cleanly on SIGTERM (exit_code={exit_code})\n{logs}"
            assert stopped_event in logs, f"{container} missing clean shutdown event {stopped_event}\n{logs}"
            if '"force_cancelled":' in logs:
                assert '"force_cancelled": 0' in logs, f"{container} had force-cancelled tasks:\n{logs}"
        finally:
            _wsl("docker", "start", container, timeout=30.0)

    # Wait for all 4 workers to become healthy again and verify auth-worker probe == 1.0
    deadline = time.monotonic() + 35.0
    while time.monotonic() < deadline:
        statuses = [
            _wsl("docker", "inspect", "-f", "{{.State.Health.Status}}", c).stdout.strip()
            for c, _ in workers
        ]
        if all(s == "healthy" for s in statuses):
            break
        time.sleep(1.0)
    else:
        raise AssertionError(f"Workers did not return healthy after graceful restart: {statuses}")

    # Verify auth-worker RSS strictly well below its unchanged 224 MiB cap and total PG connections within budget.
    mem_raw = _wsl(
        "docker",
        "stats",
        "--no-stream",
        "--format",
        "{{.Name}}\t{{.MemUsage}}\t{{.MemPerc}}",
        "booktrade-bt3-auth-worker-1",
    ).stdout.strip()
    assert "224MiB" in mem_raw, f"auth-worker mem_limit must remain 224MiB (got {mem_raw})"
    pct = float(mem_raw.split("\t")[-1].rstrip("%"))
    assert pct < 78.0, f"Optimized auth-worker RSS should stay below 78% of 224MiB (even with OTel), got {mem_raw}"

    # Verify governance metrics are exposed on service /metrics endpoints.
    order_metrics = _wsl(
        "docker",
        "exec",
        "booktrade-bt3-order-api-1",
        "python",
        "-c",
        "from urllib.request import urlopen; print(urlopen('http://127.0.0.1:8000/metrics', timeout=2).read().decode())",
    ).stdout
    assert "bt3_circuit_breaker_state" in order_metrics
    assert "bt3_bulkhead_limit" in order_metrics
    assert "bt3_order_db_pool_checked_out" in order_metrics

    # Verify PostgreSQL connection count stays strictly within M0 budget (<= 44 active app conns / 150 max).
    pg_out = _wsl(
        "docker",
        "exec",
        "booktrade-bt3-postgres-1",
        "sh",
        "-c",
        "psql -U \"$POSTGRES_USER\" -d postgres -tAc \"SELECT count(*) FROM pg_stat_activity WHERE usename LIKE 'bt3_%';\"",
    ).stdout.strip()
    assert int(pg_out) <= 44, f"BT3 PG app connections exceeded 44 cap: {pg_out}"

    # Verify unique trace-safe JSON structure of governance snapshot on order-api.
    snap = _wsl(
        "docker",
        "exec",
        "booktrade-bt3-order-api-1",
        "python",
        "-c",
        (
            "import json; from services.order.app import create_app; "
            "from bt_common.http_client import RESERVATION_RPC_TIMEOUT; "
            "print(json.dumps({'overall': RESERVATION_RPC_TIMEOUT.overall_budget}))"
        ),
    ).stdout.strip()
    assert json.loads(snap)["overall"] == 2.0
