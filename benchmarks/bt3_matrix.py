"""Formal Monolith (`47f063f`) vs BT3 Microservices E1-E6 Performance Matrix Runner (BT3-M6-T2).

Reuses `benchmarks/locustfile.py`, `LOCUST_LAUNCHER`, and `benchmarks/load_contracts.py` without
duplicating load-testing frameworks. Executes strictly sequentially (one active stack at a time in WSL2)
with >=3 repetitions per experiment, 2s warmup before measurement windows, saving all raw CSV/JSON
artifacts, medians, and [min, max] ranges under `docs/performance/bt3-m6-raw/`.

Experiments covered:
- E1: Overall architecture overhead (Mixed storefront + authenticated read; Default vs Equal-Budget).
- E2: Redis cache hit, PostgreSQL direct read (uncached), and cache-outage bounded origin protection.
- E3: Local TX vs Persist-First Sync RPC + Payment Pivot Saga (Sustained throughput separated from
      100-contender finite-stock sold-out race, plus BT3 202 timeout fallback & convergence).
- E4: Monolith vs Cross-Service Flash Sale (1,000-buyer / 100-quota sold-out burst separated from
      300-buyer / 300-quota sustained full-pipeline async order creation; 0 Auth HTTP RPC verified).
- E5: Monolith whole-app replication vs Microservices targeted hotspot scale-out (Catalog read &
      Inventory/Order trade scale-out).
- E6: Fault isolation blast radius & recovery time (Catalog outage, Cache Redis outage, RabbitMQ
      outage during Payment Pivot).
"""

from __future__ import annotations

import argparse
import asyncio
from collections import Counter
import csv
import json
from math import ceil
import os
from pathlib import Path
import statistics
import subprocess
import sys
import time
from typing import Any
from uuid import uuid4

import httpx

from benchmarks.load import BOOK_COUNT, LOCUST_LAUNCHER, ROOT, hidden_window, stop

WSL = ["wsl.exe", "-d", "Ubuntu-24.04", "-u", "root", "--exec"]
DEFAULT_LOCUST_SITE = r"D:\Code\fastapi\.booktrade-locust-1795097924313"
BENCH_PAY_SECRET = "bt3-m6-ephemeral-benchmark-payment-secret-20261206"
REPEATS = 3


def _wsl(*args: str, input_text: str | None = None, timeout: float = 180.0, check: bool = True) -> str:
    res = subprocess.run(
        [*WSL, *args],
        input=input_text,
        text=True,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
        timeout=timeout,
        check=False,
    )
    if check and res.returncode != 0:
        raise RuntimeError(
            f"WSL command failed (exit={res.returncode}): {' '.join(args[:6])}\n"
            f"STDOUT:\n{res.stdout[-1200:]}\nSTDERR:\n{res.stderr[-2000:]}"
        )
    return res.stdout


def _clear_redis_prefix(container: str, pattern: str) -> None:
    lua = (
        "local cur='0'; local deleted=0; "
        "repeat local r=redis.call('SCAN', cur, 'MATCH', ARGV[1], 'COUNT', 500); "
        "cur=r[1]; local ks=r[2]; "
        "if #ks>0 then deleted=deleted+redis.call('DEL', unpack(ks)) end; "
        "until cur=='0'; return deleted"
    )
    _wsl("docker", "exec", container, "redis-cli", "EVAL", lua, "0", pattern)


def _wsl_repo() -> str:
    return _wsl("wslpath", "-a", ROOT.as_posix()).strip()


def _pct_dist(values: list[float]) -> dict[str, float]:
    if not values:
        return {"p50": 0.0, "p95": 0.0, "p99": 0.0}
    arr = sorted(values)
    return {
        "p50": round(arr[max(0, ceil(len(arr) * 0.50) - 1)], 2),
        "p95": round(arr[max(0, ceil(len(arr) * 0.95) - 1)], 2),
        "p99": round(arr[max(0, ceil(len(arr) * 0.99) - 1)], 2),
    }


def _agg_series(trials: list[dict[str, Any]], keys: tuple[str, ...]) -> dict[str, Any]:
    summary: dict[str, Any] = {}
    for k in keys:
        vals = [float(t[k]) for t in trials if t.get(k) is not None]
        if vals:
            summary[k] = {
                "median": round(statistics.median(vals), 2),
                "min": round(min(vals), 2),
                "max": round(max(vals), 2),
            }
    return summary


def _sample_project_resources_start(project: str) -> dict[str, Any]:
    code = """
import json, subprocess, sys, time
project = sys.argv[1]
names = [n.strip() for n in subprocess.check_output(
    ["docker", "ps", "--filter", f"label=com.docker.compose.project={project}", "--format", "{{.Names}}"],
    text=True
).splitlines() if n.strip()]
out = {}
for n in names:
    cid = subprocess.check_output(["docker", "inspect", "-f", "{{.Id}}", n], text=True).strip()
    usec = 0
    for p in (f"/sys/fs/cgroup/system.slice/docker-{cid}.scope/cpu.stat", f"/sys/fs/cgroup/docker/{cid}/cpu.stat"):
        try:
            for line in open(p):
                if line.startswith("usage_usec "):
                    usec = int(line.split()[1]); break
            break
        except FileNotFoundError:
            pass
    out[n] = {"cid": cid, "usec": usec}
print(json.dumps({"ts": time.monotonic(), "containers": out}))
"""
    return json.loads(_wsl("python3", "-I", "-c", code, project).strip())


def _sample_project_resources_end(project: str, start_snap: dict[str, Any], pg_container: str, pg_user_filter: str) -> dict[str, Any]:
    code = """
import json, subprocess, sys, time
project, start_raw, pg_container, pg_filter = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
start = json.loads(start_raw)
dt = max(0.05, time.monotonic() - float(start["ts"]))
per_container = {}
total_cpu = 0.0
total_rss = 0.0
for n, info in start["containers"].items():
    cid = info["cid"]
    usec = info["usec"]
    for p in (f"/sys/fs/cgroup/system.slice/docker-{cid}.scope/cpu.stat", f"/sys/fs/cgroup/docker/{cid}/cpu.stat"):
        try:
            for line in open(p):
                if line.startswith("usage_usec "):
                    usec = int(line.split()[1]); break
            break
        except FileNotFoundError:
            pass
    rss_mib = 0.0
    for mp in (f"/sys/fs/cgroup/system.slice/docker-{cid}.scope/memory.current", f"/sys/fs/cgroup/docker/{cid}/memory.current"):
        try:
            cur = int(open(mp).read().strip())
            st = mp.replace("memory.current", "memory.stat")
            inact = 0
            for line in open(st):
                if line.startswith("inactive_file "):
                    inact = int(line.split()[1]); break
            rss_mib = round(max(0, cur - inact) / (1024 * 1024), 2)
            break
        except FileNotFoundError:
            pass
    cpu_pct = round(max(0.0, (usec - info["usec"]) / (dt * 1_000_000) * 100.0), 2)
    short = n.replace(f"{project}-", "")
    per_container[short] = {"cpu_pct": cpu_pct, "rss_mib": rss_mib}
    total_cpu += cpu_pct
    total_rss += rss_mib

pg_conns = 0
try:
    raw = subprocess.check_output(
        ["docker", "exec", pg_container, "sh", "-c",
         f'psql -U "$POSTGRES_USER" -d postgres -tAc "SELECT count(*) FROM pg_stat_activity WHERE {pg_filter};"'],
        text=True
    ).strip()
    pg_conns = int(raw or "0")
except Exception:
    pass

print(json.dumps({
    "total_cpu_pct": round(total_cpu, 2),
    "total_rss_mib": round(total_rss, 2),
    "pg_app_connections": pg_conns,
    "containers": per_container,
}))
"""
    return json.loads(
        _wsl("python3", "-I", "-c", code, project, json.dumps(start_snap), pg_container, pg_user_filter).strip()
    )


async def _run_locust(
    csv_dir: Path,
    trial_id: str,
    user_class: str,
    bench_data: dict[str, Any],
    *,
    users: int,
    seconds: int,
    contenders: int | None = None,
    project: str,
    pg_container: str,
    pg_filter: str,
) -> dict[str, Any]:
    csv_dir.mkdir(parents=True, exist_ok=True)
    clean_env = {k: v for k, v in os.environ.items() if not k.startswith("LOCUST_")}
    if os.path.exists(DEFAULT_LOCUST_SITE):
        clean_env.setdefault("BOOKTRADE_LOCUST_SITE", DEFAULT_LOCUST_SITE)
    clean_env["BOOKTRADE_BENCH_DATA"] = json.dumps({**bench_data, "contenders": contenders})

    snap0 = _sample_project_resources_start(project)
    t0 = time.perf_counter()
    log_path = csv_dir / f"{trial_id}.log"
    with log_path.open("wb") as log_file:
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-s",
            "-c",
            LOCUST_LAUNCHER,
            "-f",
            str(ROOT / "benchmarks" / "locustfile.py"),
            user_class,
            "--host",
            bench_data["host"],
            "--headless",
            "--only-summary",
            "-u",
            str(users),
            "-r",
            str(users),
            "-t",
            f"{seconds}s",
            "--stop-timeout",
            "5",
            "--exit-code-on-error",
            "0",
            "--csv",
            str(csv_dir / trial_id),
            "--csv-full-history",
            cwd=ROOT,
            env=clean_env,
            stdout=log_file,
            stderr=log_file,
            **hidden_window(),
        )
        try:
            code = await asyncio.wait_for(proc.wait(), seconds + 35)
        finally:
            await stop(proc)
    elapsed = round(time.perf_counter() - t0, 3)
    res_metrics = _sample_project_resources_end(project, snap0, pg_container, pg_filter)
    if code != 0:
        tail = log_path.read_text(encoding="utf-8", errors="replace")[-1500:]
        raise RuntimeError(f"Locust {trial_id} failed (exit={code}):\n{tail}")

    with (csv_dir / f"{trial_id}_final.csv").open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    total = next(r for r in rows if r["Name"] == "Aggregated")
    req_cnt = int(total["Request Count"])
    fail_cnt = int(total["Failure Count"])
    outcomes = {r["Name"]: int(r["Request Count"]) for r in rows if r is not total}
    by_op = {
        r["Name"]: {
            "count": int(r["Request Count"]),
            "rps": round(float(r["Requests/s"]), 2),
            "p50_ms": float(r["50%"]),
            "p95_ms": float(r["95%"]),
            "p99_ms": float(r["99%"]),
        }
        for r in rows
        if r is not total
    }
    return {
        "trial_id": trial_id,
        "users": users,
        "duration_s": seconds,
        "elapsed_s": elapsed,
        "requests": req_cnt,
        "failures": fail_cnt,
        "error_rate_pct": round((fail_cnt / req_cnt * 100.0) if req_cnt else 0.0, 4),
        "http_rps": round(float(total["Requests/s"]), 2),
        "p50_ms": float(total["50%"]),
        "p95_ms": float(total["95%"]),
        "p99_ms": float(total["99%"]),
        "outcomes": outcomes,
        "by_operation": by_op,
        "resources": res_metrics,
    }


async def _safe_code(coro: Any) -> int:
    try:
        resp = await coro
        return int(resp.status_code)
    except httpx.HTTPError:
        return 0


async def _warmup(host: str, book_uid: str, token: str) -> None:
    async with httpx.AsyncClient(base_url=host, trust_env=False, timeout=5.0) as c:
        for _ in range(8):
            await c.get("/api/v1/books/?page_size=20")
            await c.get(f"/api/v1/books/{book_uid}")
            await c.get("/api/v1/listings/?in_stock=true&page_size=20")
            await c.get("/api/v1/auth/me", headers={"Authorization": f"Bearer {token}"})


# ---------------------------------------------------------------------------
# BT3 4-Service Benchmark Suite
# ---------------------------------------------------------------------------


def _prepare_bt3_bench_overlay(
    *,
    otel_enabled: bool = True,
    api_cpus: str = "1.0",
    api_mem: str = "160m",
) -> None:
    repo = _wsl_repo()
    src_nginx = (ROOT / "deploy" / "bt3" / "nginx" / "nginx.conf").read_text(encoding="utf-8")
    bench_nginx = (
        src_nginx.replace("rate=80r/s;", "rate=5000r/s;")
        .replace("burst=40 nodelay;", "burst=1000 nodelay;")
        .replace("access_log /dev/stdout bt3_gateway;", "access_log off;")
    )
    overlay = f"""
services:
  auth-api:
    cpus: {api_cpus}
    mem_limit: {api_mem}
    environment:
      OTEL_TRACES_ENABLED: "{'true' if otel_enabled else 'false'}"
  catalog-api:
    cpus: {api_cpus}
    mem_limit: {api_mem}
    environment:
      OTEL_TRACES_ENABLED: "{'true' if otel_enabled else 'false'}"
  inventory-api:
    cpus: {api_cpus}
    mem_limit: {api_mem}
    environment:
      FLASH_SALE_TEST_MODE: "true"
      OTEL_TRACES_ENABLED: "{'true' if otel_enabled else 'false'}"
  inventory-worker:
    environment:
      FLASH_SALE_TEST_MODE: "true"
      OTEL_TRACES_ENABLED: "{'true' if otel_enabled else 'false'}"
  order-api:
    cpus: {api_cpus}
    mem_limit: {api_mem}
    environment:
      FLASH_SALE_TEST_MODE: "true"
      SIMULATED_PAYMENT_SECRET: "{BENCH_PAY_SECRET}"
      OTEL_TRACES_ENABLED: "{'true' if otel_enabled else 'false'}"
  order-worker:
    environment:
      FLASH_SALE_TEST_MODE: "true"
      SIMULATED_PAYMENT_SECRET: "{BENCH_PAY_SECRET}"
      OTEL_TRACES_ENABLED: "{'true' if otel_enabled else 'false'}"
  gateway:
    volumes:
      - /tmp/bt3-bench-nginx.conf:/etc/nginx/nginx.conf:ro
      - {repo}/deploy/bt3/nginx/proxy_common.conf:/etc/nginx/proxy_common.conf:ro
"""
    _wsl("sh", "-c", "cat > /tmp/bt3-bench-nginx.conf", input_text=bench_nginx)
    _wsl("sh", "-c", "cat > /tmp/bt3-bench-overlay.yml", input_text=overlay)


def _bt3_compose(*args: str) -> str:
    repo = _wsl_repo()
    return _wsl(
        "docker",
        "compose",
        "-p",
        "booktrade-bt3",
        "--env-file",
        "/home/panda/.booktrade-bt3.env",
        "-f",
        f"{repo}/deploy/bt3/compose.bt3.yml",
        "-f",
        "/tmp/bt3-bench-overlay.yml",
        *args,
        timeout=180.0,
    )


def _seed_bt3_benchmark_fixture(run_id: str) -> dict[str, Any]:
    """Seed 2,000 books, 1 seller, 1,000 buyers (Ed25519 tokens + Redis sessions), and trade/race/flash listings."""
    auth_seed = """
import asyncio, json, sys
from uuid import UUID, uuid4
from services.auth.db import get_session_factory
from services.auth.models import AuthUser
from services.auth.security import issue_session_tokens
from sqlalchemy import text

async def main(run_id):
    sessions = get_session_factory()
    seller = {"uid": str(uuid4()), "username": f"s{run_id[:7]}", "email": f"s-{run_id}@bench.local"}
    buyers = [
        {"uid": str(uuid4()), "username": f"b{i:04d}{run_id[:3]}", "email": f"b-{run_id}-{i}@bench.local"}
        for i in range(1000)
    ]
    all_users = [seller, *buyers]
    async with sessions.begin() as s:
        await s.execute(
            text(
                "INSERT INTO users (uid, username, email, first_name, last_name, role, is_verified, "
                "is_active, password_hash, security_version, profile_version, created_at, update_at) "
                "VALUES (:uid, :username, :email, 'Bench', 'User', 'user', true, true, 'bench-disabled', 1, 1, now(), now())"
            ),
            all_users,
        )
    seller_obj = AuthUser(
        uid=UUID(seller["uid"]), username=seller["username"], email=seller["email"],
        first_name="Bench", last_name="Seller", role="user", is_verified=True, is_active=True,
        password_hash="bench-disabled", security_version=1, profile_version=1,
    )
    seller_tok = issue_session_tokens(seller_obj)["access_token"]
    buyer_toks = []
    for b in buyers:
        u = AuthUser(
            uid=UUID(b["uid"]), username=b["username"], email=b["email"],
            first_name="Bench", last_name="Buyer", role="user", is_verified=True, is_active=True,
            password_hash="bench-disabled", security_version=1, profile_version=1,
        )
        buyer_toks.append(issue_session_tokens(u)["access_token"])
    print(json.dumps({"seller": seller, "buyers": buyers, "seller_token": seller_tok, "buyer_tokens": buyer_toks}))

asyncio.run(main(sys.argv[1]))
"""
    auth_info = json.loads(
        _wsl("docker", "exec", "-i", "booktrade-bt3-auth-api-1", "python", "-c", auth_seed, run_id).strip().splitlines()[-1]
    )

    cat_seed = """
import asyncio, json, sys
from hashlib import md5
from uuid import UUID
from sqlalchemy import text
from services.catalog.db import get_session_factory

async def main(run_id, seller_uid, book_count):
    sessions = get_session_factory()
    books = [str(UUID(md5(f"{run_id}-{i}".encode()).hexdigest())) for i in range(1, int(book_count) + 1)]
    async with sessions.begin() as s:
        await s.execute(
            text(
                "INSERT INTO books (uid, user_uid, title, author, publisher, published_date, published_date_precision, "
                "page_count, language, lifecycle_status, catalog_version, created_at, update_at) "
                "SELECT md5(:run || '-' || CAST(n AS text))::uuid, CAST(:seller AS uuid), 'Perf catalog ' || n, "
                "'Perf Author', 'Benchmark', DATE '2020-01-01', 'day', 120, 'zh', 'ACTIVE', 1, "
                "clock_timestamp() - n * interval '1 second', clock_timestamp() "
                "FROM generate_series(1, CAST(:cnt AS integer)) AS seed(n)"
            ),
            {"run": run_id, "seller": seller_uid, "cnt": int(book_count)},
        )
    print(json.dumps({"books": books[:200], "all_book_count": int(book_count)}))

asyncio.run(main(sys.argv[1], sys.argv[2], sys.argv[3]))
"""
    cat_info = json.loads(
        _wsl(
            "docker",
            "exec",
            "-i",
            "booktrade-bt3-catalog-api-1",
            "python",
            "-c",
            cat_seed,
            run_id,
            auth_info["seller"]["uid"],
            str(BOOK_COUNT),
        )
        .strip()
        .splitlines()[-1]
    )

    inv_seed = """
import asyncio, json, sys
from hashlib import md5
from uuid import UUID, uuid4
from sqlalchemy import text
from services.inventory.db import get_session_factory

def _buid(run_id: str, bidx: int) -> str:
    return str(UUID(md5(f"{run_id}-{bidx}".encode()).hexdigest()))

async def main(run_id, seller_uid, seller_username, book_count):
    sessions = get_session_factory()
    trade_listings = [str(uuid4()) for _ in range(20)]
    race_listings = [str(uuid4()) for _ in range(3)]
    flash_listings = [str(uuid4()) for _ in range(8)]
    async with sessions.begin() as s:
        await s.execute(
            text(
                "INSERT INTO seller_projection (user_uid, username, is_verified, source_version, updated_at) "
                "VALUES (CAST(:uid AS uuid), :uname, true, 1, clock_timestamp()) ON CONFLICT (user_uid) DO NOTHING"
            ),
            {"uid": seller_uid, "uname": seller_username},
        )
        await s.execute(
            text(
                "INSERT INTO book_catalog_projection (book_uid, title, author, publisher, published_date, "
                "published_date_precision, page_count, language, owner_uid, source_version, deletion_barrier, "
                "created_at, update_at, updated_at) "
                "SELECT md5(:run || '-' || CAST(n AS text))::uuid, 'Perf catalog ' || n, 'Perf Author', "
                "'Benchmark', DATE '2020-01-01', 'day', 120, 'zh', CAST(:seller AS uuid), 1, false, "
                "clock_timestamp() - n * interval '1 second', clock_timestamp(), clock_timestamp() "
                "FROM generate_series(1, CAST(:cnt AS integer)) AS seed(n)"
            ),
            {"run": run_id, "seller": seller_uid, "cnt": int(book_count)},
        )
        for idx, luid in enumerate(trade_listings):
            await s.execute(
                text(
                    "INSERT INTO listings (uid, book_uid, seller_uid, price_cents, condition, stock, reserved_stock, flash_stock, status, created_at, update_at) "
                    "VALUES (CAST(:uid AS uuid), CAST(:buid AS uuid), CAST(:seller AS uuid), 1200, 'GOOD', 5000, 0, 0, 'ACTIVE', now(), now())"
                ),
                {"uid": luid, "buid": _buid(run_id, idx + 1), "seller": seller_uid},
            )
        for idx, luid in enumerate(race_listings):
            await s.execute(
                text(
                    "INSERT INTO listings (uid, book_uid, seller_uid, price_cents, condition, stock, reserved_stock, flash_stock, status, created_at, update_at) "
                    "VALUES (CAST(:uid AS uuid), CAST(:buid AS uuid), CAST(:seller AS uuid), 1200, 'GOOD', 10, 0, 0, 'ACTIVE', now(), now())"
                ),
                {"uid": luid, "buid": _buid(run_id, 30 + idx), "seller": seller_uid},
            )
        for idx, luid in enumerate(flash_listings):
            stock = 100 if idx < 4 else 300
            await s.execute(
                text(
                    "INSERT INTO listings (uid, book_uid, seller_uid, price_cents, condition, stock, reserved_stock, flash_stock, status, created_at, update_at) "
                    "VALUES (CAST(:uid AS uuid), CAST(:buid AS uuid), CAST(:seller AS uuid), 999, 'GOOD', :stock, 0, 0, 'ACTIVE', now(), now())"
                ),
                {"uid": luid, "buid": _buid(run_id, 50 + idx), "seller": seller_uid, "stock": stock},
            )
    print(json.dumps({"trade_listings": trade_listings, "race_listings": race_listings, "flash_listings": flash_listings}))

asyncio.run(main(sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]))
"""
    inv_info = json.loads(
        _wsl(
            "docker",
            "exec",
            "-i",
            "booktrade-bt3-inventory-worker-1",
            "python",
            "-c",
            inv_seed,
            run_id,
            auth_info["seller"]["uid"],
            auth_info["seller"]["username"],
            str(BOOK_COUNT),
        )
        .strip()
        .splitlines()[-1]
    )
    return {**auth_info, **cat_info, **inv_info, "run_id": run_id}


def _cleanup_bt3_benchmark_fixture(fixture: dict[str, Any]) -> None:
    seller_uid = fixture["seller"]["uid"]
    buyer_uids = [b["uid"] for b in fixture["buyers"]]
    all_uids = [seller_uid, *buyer_uids]
    time.sleep(1.5)

    inv_clean = """
import asyncio, sys
from sqlalchemy import text
from services.inventory.db import get_session_factory
async def main(seller):
    async with get_session_factory().begin() as s:
        await s.execute(text("DELETE FROM outbox_events WHERE status IN ('PUBLISHED','COMPLETED')"))
        await s.execute(text("DELETE FROM inbox_messages WHERE received_at > now() - interval '2 hours'"))
        await s.execute(text("DELETE FROM flash_requests WHERE activity_uid IN (SELECT uid FROM flash_activities WHERE listing_uid IN (SELECT uid FROM listings WHERE seller_uid = CAST(:s AS uuid)))"), {"s": seller})
        await s.execute(text("DELETE FROM inventory_reservations WHERE seller_uid = CAST(:s AS uuid) OR listing_uid IN (SELECT uid FROM listings WHERE seller_uid = CAST(:s AS uuid))"), {"s": seller})
        await s.execute(text("DELETE FROM flash_activities WHERE listing_uid IN (SELECT uid FROM listings WHERE seller_uid = CAST(:s AS uuid))"), {"s": seller})
        await s.execute(text("DELETE FROM listings WHERE seller_uid = CAST(:s AS uuid)"), {"s": seller})
        await s.execute(text("DELETE FROM book_catalog_projection WHERE owner_uid = CAST(:s AS uuid)"), {"s": seller})
        await s.execute(text("DELETE FROM seller_projection WHERE user_uid = CAST(:s AS uuid)"), {"s": seller})
asyncio.run(main(sys.argv[1]))
"""
    _wsl("docker", "exec", "-i", "booktrade-bt3-inventory-worker-1", "python", "-c", inv_clean, seller_uid)
    time.sleep(1.0)

    ord_clean = """
import asyncio, json, sys
from sqlalchemy import text
from services.order.db import get_session_factory
async def main(uids_json):
    uids = json.loads(uids_json)
    async with get_session_factory().begin() as s:
        await s.execute(text("DELETE FROM outbox_events WHERE status IN ('PUBLISHED','COMPLETED')"))
        await s.execute(text("DELETE FROM inbox_messages WHERE received_at > now() - interval '2 hours'"))
        await s.execute(text("DELETE FROM saga_operations WHERE buyer_uid = ANY(CAST(:uids AS uuid[]))"), {"uids": uids})
        await s.execute(text("DELETE FROM orders WHERE buyer_uid = ANY(CAST(:uids AS uuid[]))"), {"uids": uids})
asyncio.run(main(sys.stdin.read()))
"""
    _wsl("docker", "exec", "-i", "booktrade-bt3-order-worker-1", "python", "-c", ord_clean, input_text=json.dumps(buyer_uids))

    cat_clean = """
import asyncio, sys
from sqlalchemy import text
from services.catalog.db import get_session_factory
async def main(seller):
    async with get_session_factory().begin() as s:
        await s.execute(text("DELETE FROM books WHERE user_uid = CAST(:s AS uuid)"), {"s": seller})
asyncio.run(main(sys.argv[1]))
"""
    _wsl("docker", "exec", "-i", "booktrade-bt3-catalog-api-1", "python", "-c", cat_clean, seller_uid)

    auth_clean = """
import asyncio, json, sys
from sqlalchemy import text
from services.auth.db import get_session_factory
async def main(uids_json):
    uids = json.loads(uids_json)
    async with get_session_factory().begin() as s:
        await s.execute(text("DELETE FROM users WHERE uid = ANY(CAST(:uids AS uuid[]))"), {"uids": uids})
asyncio.run(main(sys.stdin.read()))
"""
    _wsl("docker", "exec", "-i", "booktrade-bt3-auth-api-1", "python", "-c", auth_clean, input_text=json.dumps(all_uids))
    _clear_redis_prefix("booktrade-bt3-redis-cache-1", "booktrade:bt3:*")


async def _run_flash_burst_trial(
    *,
    host: str,
    seller_token: str,
    buyer_tokens: list[str],
    listing_uid: str,
    quota: int,
    concurrency: int,
    is_bt3: bool,
    project: str,
    pg_container: str,
    pg_filter: str,
    csv_dir: Path,
    trial_id: str,
) -> dict[str, Any]:
    async with httpx.AsyncClient(base_url=host, trust_env=False, timeout=15.0) as client:
        now_utc = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - 60))
        end_utc = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 3600))
        create_r = await client.post(
            "/api/v1/flash-sales/",
            headers={"Authorization": f"Bearer {seller_token}"},
            json={
                "listing_uid": listing_uid,
                "quota": quota,
                "price_cents": 499,
                "admission_mode": "REDIS",
                "starts_at": now_utc,
                "ends_at": end_utc,
            },
        )
        create_r.raise_for_status()
        act_uid = create_r.json()["uid"]
        act_r = await client.post(
            f"/api/v1/flash-sales/{act_uid}/activate",
            headers={"Authorization": f"Bearer {seller_token}"},
        )
        act_r.raise_for_status()

        # Record auth-api HTTP requests before burst on BT3 to prove 0 Auth HTTP RPC!
        auth_req_before = 0
        if is_bt3:
            m_raw = _wsl(
                "docker", "exec", "booktrade-bt3-auth-api-1", "python", "-c",
                "from urllib.request import urlopen; print(urlopen('http://127.0.0.1:8000/metrics',timeout=2).read().decode())"
            )
            auth_req_before = sum(
                float(line.split()[-1])
                for line in m_raw.splitlines()
                if line.startswith("booktrade_http_requests_total{") and 'route="/internal/' in line
            )

        snap0 = _sample_project_resources_start(project)
        jobs = iter(enumerate(buyer_tokens))
        req_rows: list[dict[str, Any]] = []
        visible_at: dict[str, float] = {}
        samples: list[dict[str, Any]] = []
        done_ev = asyncio.Event()
        begin = time.perf_counter()

        async def _worker() -> None:
            for idx, tok in jobs:
                sent_s = time.perf_counter() - begin
                r = await client.post(
                    f"/api/v1/flash-sales/{act_uid}/purchase",
                    json={"quantity": 1, "expected_price_cents": 499},
                    headers={
                        "Authorization": f"Bearer {tok}",
                        "Idempotency-Key": f"{trial_id}-{idx}",
                        "X-Flash-Generation": "1",
                    },
                )
                end_s = time.perf_counter() - begin
                try:
                    body = r.json()
                except ValueError:
                    body = {}
                req_rows.append(
                    {
                        "op": idx,
                        "status": r.status_code,
                        "request_id": body.get("request_id"),
                        "sent_s": round(sent_s, 4),
                        "reply_s": round(end_s, 4),
                        "http_ms": round((end_s - sent_s) * 1000.0, 2),
                    }
                )

        async def _observer() -> None:
            while not done_ev.is_set():
                if is_bt3:
                    probe_sql = (
                        f"psql -U bt3_admin -d order_db -tAc "
                        f"\"SELECT uid FROM orders WHERE flash_activity_uid='{act_uid}';\""
                    )
                else:
                    probe_sql = (
                        f"psql -U booktrade_test -d booktrade_test -tAc "
                        f"\"SELECT uid FROM orders WHERE flash_activity_uid='{act_uid}';\""
                    )
                raw = await asyncio.to_thread(_wsl, "docker", "exec", pg_container, "sh", "-c", probe_sql)
                used = time.perf_counter() - begin
                uids = [u.strip() for u in raw.splitlines() if u.strip()]
                for u in uids:
                    visible_at.setdefault(u, used)
                samples.append({"seconds": round(used, 3), "orders": len(uids)})
                await asyncio.sleep(0.08)

        obs_task = asyncio.create_task(_observer())
        try:
            await asyncio.gather(*(_worker() for _ in range(concurrency)))
            ingress_s = time.perf_counter() - begin
            admitted_cnt = sum(1 for r in req_rows if r["status"] in (200, 202))
            expected_orders = min(quota, admitted_cnt)
            deadline = time.perf_counter() + 30.0
            while len(visible_at) < expected_orders and time.perf_counter() < deadline:
                await asyncio.sleep(0.08)
            if is_bt3 and expected_orders > 0:
                while time.perf_counter() < deadline:
                    succ_raw = await asyncio.to_thread(
                        _wsl,
                        "docker",
                        "exec",
                        pg_container,
                        "sh",
                        "-c",
                        f"psql -U bt3_admin -d inventory_db -tAc \"SELECT count(*) FROM flash_requests WHERE activity_uid='{act_uid}' AND status='SUCCEEDED';\"",
                    )
                    if int(succ_raw.strip() or "0") >= expected_orders:
                        break
                    await asyncio.sleep(0.08)
        finally:
            done_ev.set()
            await obs_task

        res_metrics = _sample_project_resources_end(project, snap0, pg_container, pg_filter)

        auth_rpc_delta = 0.0
        if is_bt3:
            m_raw2 = _wsl(
                "docker", "exec", "booktrade-bt3-auth-api-1", "python", "-c",
                "from urllib.request import urlopen; print(urlopen('http://127.0.0.1:8000/metrics',timeout=2).read().decode())"
            )
            auth_req_after = sum(
                float(line.split()[-1])
                for line in m_raw2.splitlines()
                if line.startswith("booktrade_http_requests_total{") and 'route="/internal/' in line
            )
            auth_rpc_delta = round(auth_req_after - auth_req_before, 2)

        statuses = Counter(r["status"] for r in req_rows)
        admitted_rows = [r for r in req_rows if r["status"] == 202]
        e2e_latencies = []
        for r in admitted_rows:
            rid = r.get("request_id") or ""
            ord_uid = rid.split(".", 1)[-1] if "." in rid else rid
            if ord_uid in visible_at:
                e2e_latencies.append(max(0.0, (visible_at[ord_uid] - r["sent_s"]) * 1000.0))

        rec_r = await client.get(
            f"/api/v1/flash-sales/{act_uid}/reconciliation",
            headers={"Authorization": f"Bearer {seller_token}"},
        )
        rec_r.raise_for_status()
        rec_diffs = rec_r.json()
        close_r = await client.post(
            f"/api/v1/flash-sales/{act_uid}/close",
            headers={"Authorization": f"Bearer {seller_token}"},
        )
        close_r.raise_for_status()

    csv_dir.mkdir(parents=True, exist_ok=True)
    with (csv_dir / f"{trial_id}_requests.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(req_rows[0].keys()))
        w.writeheader()
        w.writerows(req_rows)

    last_commit_s = max(visible_at.values()) if visible_at else ingress_s
    return {
        "trial_id": trial_id,
        "total_requests": len(buyer_tokens),
        "quota": quota,
        "statuses": {str(k): v for k, v in sorted(statuses.items())},
        "committed_orders": len(visible_at),
        "ingress_seconds": round(ingress_s, 3),
        "http_rps": round(len(buyer_tokens) / ingress_s, 2),
        "admit_202_rps": round(statuses.get(202, 0) / ingress_s, 2),
        "authoritative_order_tps": round(len(visible_at) / last_commit_s, 2),
        "http_latency_ms": _pct_dist([r["http_ms"] for r in req_rows]),
        "e2e_order_latency_ms": _pct_dist(e2e_latencies),
        "auth_internal_rpc_calls": auth_rpc_delta,
        "reconciliation_diffs": rec_diffs,
        "error_rate_pct": round(
            sum(v for k, v in statuses.items() if k not in (200, 202, 409)) / len(buyer_tokens) * 100.0, 4
        ),
        "resources": res_metrics,
    }


async def run_bt3_suite(out_root: Path) -> dict[str, Any]:
    out_dir = out_root / "bt3"
    out_dir.mkdir(parents=True, exist_ok=True)
    host = "http://127.0.0.1:18180"
    project = "booktrade-bt3"
    pg_container = "booktrade-bt3-postgres-1"
    pg_filter = "usename LIKE 'bt3_%'"

    _prepare_bt3_bench_overlay(otel_enabled=True, api_cpus="1.0", api_mem="160m")
    _bt3_compose("up", "-d", "--wait", "--remove-orphans")

    run_id = uuid4().hex[:10]
    fixture = _seed_bt3_benchmark_fixture(run_id)
    res_file = out_dir / "bt3-results.json"
    if res_file.exists():
        results: dict[str, Any] = json.loads(res_file.read_text(encoding="utf-8"))
    else:
        results = {"stack": "microservices_bt3", "experiments": {}}

    def _save(stage: str) -> None:
        print(f"[BT3] Completed {stage} -> saving bt3-results.json", flush=True)
        (out_dir / "bt3-results.json").write_text(json.dumps(results, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    try:
        base_data = {
            "host": host,
            "guard": run_id,
            "books": fixture["books"],
            "tokens": fixture["buyer_tokens"][:50],
            "buyer": f"Bearer {fixture['buyer_tokens'][0]}",
            "trade_listings": fixture["trade_listings"],
            "listings": {
                "browse": fixture["trade_listings"][0],
                "race": fixture["race_listings"][0],
                "idempotency": fixture["trade_listings"][1],
            },
            "payment_secret": BENCH_PAY_SECRET,
            "pay_orders": True,
        }

        # ---- E1: Default (OTel on) vs Equal-4 (OTel off, 4x1.0 CPU / 640m) vs Equal-1Core (4x0.25=1.0 CPU) ----
        if "E1_arch_overhead" not in results["experiments"]:
            e1: dict[str, Any] = {}
            for cfg_name, otel_flag, cpus in (
                ("default_4svc_otel_on", True, "1.0"),
                ("equal_4core_640m_otel_off", False, "1.0"),
                ("equal_1core_total_capped", False, "0.25"),
            ):
                _prepare_bt3_bench_overlay(otel_enabled=otel_flag, api_cpus=cpus, api_mem="160m")
                _bt3_compose("up", "-d", "--wait", "auth-api", "catalog-api", "inventory-api", "order-api", "gateway")
                time.sleep(2.5)
                await _warmup(host, fixture["books"][0], fixture["buyer_tokens"][0])
                trials = []
                for rep in range(1, REPEATS + 1):
                    trials.append(
                        await _run_locust(
                            out_dir / "e1",
                            f"bt3-e1-{cfg_name}-{rep}",
                            "MixedArchUser",
                            base_data,
                            users=16,
                            seconds=6,
                            project=project,
                            pg_container=pg_container,
                            pg_filter=pg_filter,
                        )
                    )
                e1[cfg_name] = {"trials": trials, "summary": _agg_series(trials, ("http_rps", "p50_ms", "p95_ms", "p99_ms", "error_rate_pct"))}
            results["experiments"]["E1_arch_overhead"] = e1
            _save("E1")

        # Restore standard benchmark config (1.0 CPU per API, OTel off for pure apples-to-apples E2-E5)
        _prepare_bt3_bench_overlay(otel_enabled=False, api_cpus="1.0", api_mem="160m")
        _bt3_compose("up", "-d", "--wait", "auth-api", "catalog-api", "inventory-api", "order-api", "gateway")
        time.sleep(2.5)
        await _warmup(host, fixture["books"][0], fixture["buyer_tokens"][0])

        # ---- E2: Cache Hit, PG Direct Read, and Cache-Outage Bounded Origin Protection ----
        if "E2_cache_and_origin" not in results["experiments"]:
            e2: dict[str, Any] = {}
            hot_trials = []
            for rep in range(1, REPEATS + 1):
                await _warmup(host, fixture["books"][0], fixture["buyer_tokens"][0])
                hot_trials.append(
                    await _run_locust(
                        out_dir / "e2",
                        f"bt3-e2-cache-hit-{rep}",
                        "HotUser",
                        base_data,
                        users=16,
                        seconds=5,
                        project=project,
                        pg_container=pg_container,
                        pg_filter=pg_filter,
                    )
                )
            e2["cache_hit"] = {"trials": hot_trials, "summary": _agg_series(hot_trials, ("http_rps", "p50_ms", "p95_ms", "p99_ms"))}

            pg_trials = []
            for rep in range(1, REPEATS + 1):
                _clear_redis_prefix("booktrade-bt3-redis-cache-1", "booktrade:bt3:*")
                pg_trials.append(
                    await _run_locust(
                        out_dir / "e2",
                        f"bt3-e2-pg-direct-{rep}",
                        "PGDirectReadUser",
                        {**base_data, "profile": "detail-cold"},
                        users=16,
                        seconds=5,
                        project=project,
                        pg_container=pg_container,
                        pg_filter=pg_filter,
                    )
                )
            e2["pg_direct"] = {"trials": pg_trials, "summary": _agg_series(pg_trials, ("http_rps", "p50_ms", "p95_ms", "p99_ms"))}

            fault_cache_trials = []
            _wsl("docker", "stop", "booktrade-bt3-redis-cache-1")
            try:
                for rep in range(1, REPEATS + 1):
                    fault_cache_trials.append(
                        await _run_locust(
                            out_dir / "e2",
                            f"bt3-e2-cache-outage-bounded-{rep}",
                            "PGDirectReadUser",
                            {**base_data, "profile": "detail-fault-bound"},
                            users=24,
                            seconds=5,
                            project=project,
                            pg_container=pg_container,
                            pg_filter=pg_filter,
                        )
                    )
            finally:
                _wsl("docker", "start", "booktrade-bt3-redis-cache-1")
                time.sleep(2.0)
            e2["cache_outage_bounded"] = {
                "trials": fault_cache_trials,
                "summary": _agg_series(fault_cache_trials, ("http_rps", "p50_ms", "p95_ms", "p99_ms")),
            }
            results["experiments"]["E2_cache_and_origin"] = e2
            _save("E2")

        # ---- E3: Sustained Saga Trade (E3a) + Finite-Stock Race (E3b) + 202 Timeout Recovery (E3c) ----
        if "E3_ordinary_saga" not in results["experiments"]:
            e3: dict[str, Any] = {}
            e3a_trials = []
            for rep in range(1, REPEATS + 1):
                t_res = await _run_locust(
                    out_dir / "e3",
                    f"bt3-e3a-sustained-saga-{rep}",
                    "SustainedTradeUser",
                    {**base_data, "guard": f"{run_id}-e3a-{rep}"},
                    users=16,
                    seconds=6,
                    project=project,
                    pg_container=pg_container,
                    pg_filter=pg_filter,
                )
                # Wait for RabbitMQ CommitReservation settlement to drain to 0
                t_drain0 = time.perf_counter()
                while time.perf_counter() - t_drain0 < 15.0:
                    rem = int(
                        _wsl(
                            "docker", "exec", pg_container, "sh", "-c",
                            "psql -U bt3_admin -d order_db -tAc \"SELECT count(*) FROM saga_operations WHERE settlement_state IN ('PENDING_COMMIT','PENDING_RELEASE');\""
                        ).strip() or "0"
                    )
                    if rem == 0:
                        break
                    await asyncio.sleep(0.1)
                t_res["settlement_drain_after_window_s"] = round(time.perf_counter() - t_drain0, 3)
                paid_cnt = t_res["outcomes"].get("order-pay 200", 0)
                t_res["paid_orders"] = paid_cnt
                t_res["authoritative_order_tps"] = round(paid_cnt / (t_res["elapsed_s"] + t_res["settlement_drain_after_window_s"]), 2)
                e3a_trials.append(t_res)
            e3["sustained_saga_create_and_pay"] = {
                "trials": e3a_trials,
                "summary": _agg_series(e3a_trials, ("http_rps", "authoritative_order_tps", "p50_ms", "p95_ms", "p99_ms", "settlement_drain_after_window_s")),
            }

            e3b_trials = []
            for rep in range(1, REPEATS + 1):
                race_luid = fixture["race_listings"][rep - 1]
                r_res = await _run_locust(
                    out_dir / "e3",
                    f"bt3-e3b-finite-race-{rep}",
                    "PlaceUser",
                    {**base_data, "listings": {**base_data["listings"], "race": race_luid}},
                    users=100,
                    seconds=20,
                    contenders=100,
                    project=project,
                    pg_container=pg_container,
                    pg_filter=pg_filter,
                )
                e3b_trials.append(r_res)
            e3["finite_stock_100_race_for_10"] = {
                "trials": e3b_trials,
                "summary": _agg_series(e3b_trials, ("http_rps", "p50_ms", "p95_ms", "p99_ms")),
            }

            e3c_trials = []
            async with httpx.AsyncClient(base_url=host, trust_env=False, timeout=10.0) as client:
                for rep in range(1, REPEATS + 1):
                    _wsl("docker", "pause", "booktrade-bt3-inventory-api-1")
                    t_send0 = time.perf_counter()
                    try:
                        resps = await asyncio.gather(
                            *(
                                client.post(
                                    "/api/v1/orders/",
                                    json={"listing_uid": fixture["trade_listings"][0], "quantity": 1},
                                    headers={
                                        "Authorization": f"Bearer {fixture['buyer_tokens'][idx]}",
                                        "Idempotency-Key": f"e3c-202-{run_id}-{rep}-{idx}",
                                    },
                                )
                                for idx in range(12)
                            )
                        )
                        accepted_s = time.perf_counter() - t_send0
                    finally:
                        _wsl("docker", "unpause", "booktrade-bt3-inventory-api-1")
                    t_rec0 = time.perf_counter()
                    uids = [r.json()["uid"] for r in resps if r.status_code == 202]
                    while time.perf_counter() - t_rec0 < 25.0:
                        settled = int(
                            _wsl(
                                "docker", "exec", pg_container, "sh", "-c",
                                "psql -U bt3_admin -d order_db -tAc \"SELECT count(*) FROM saga_operations WHERE status = 'IN_FLIGHT';\""
                            ).strip() or "0"
                        )
                        if settled == 0:
                            break
                        await asyncio.sleep(0.15)
                    conv_s = round(time.perf_counter() - t_rec0, 3)
                    e3c_trials.append(
                        {
                            "trial": rep,
                            "requests": 12,
                            "accepted_202": len(uids),
                            "http_202_window_s": round(accepted_s, 3),
                            "post_unpause_convergence_s": conv_s,
                        }
                    )
            e3["timeout_202_fallback_and_convergence"] = {
                "trials": e3c_trials,
                "summary": _agg_series(e3c_trials, ("http_202_window_s", "post_unpause_convergence_s")),
            }
            results["experiments"]["E3_ordinary_saga"] = e3
            _save("E3")

        # ---- E4: Flash Sale Sold-Out (1000/100) vs Sustained Full-Pipeline (300/300) ----
        if "E4_flash_sales" not in results["experiments"]:
            e4: dict[str, Any] = {}
            e4a_trials = []
            for rep in range(1, REPEATS + 1):
                e4a_trials.append(
                    await _run_flash_burst_trial(
                        host=host,
                        seller_token=fixture["seller_token"],
                        buyer_tokens=fixture["buyer_tokens"][:1000],
                        listing_uid=fixture["flash_listings"][rep - 1],
                        quota=100,
                        concurrency=24,
                        is_bt3=True,
                        project=project,
                        pg_container=pg_container,
                        pg_filter=pg_filter,
                        csv_dir=out_dir / "e4",
                        trial_id=f"bt3-e4a-soldout-{rep}",
                    )
                )
            e4["sold_out_1000_buyers_100_quota"] = {
                "trials": e4a_trials,
                "summary": _agg_series(e4a_trials, ("http_rps", "admit_202_rps", "authoritative_order_tps", "auth_internal_rpc_calls")),
            }

            e4b_trials = []
            for rep in range(1, REPEATS + 1):
                e4b_trials.append(
                    await _run_flash_burst_trial(
                        host=host,
                        seller_token=fixture["seller_token"],
                        buyer_tokens=fixture["buyer_tokens"][:300],
                        listing_uid=fixture["flash_listings"][4 + rep - 1],
                        quota=300,
                        concurrency=24,
                        is_bt3=True,
                        project=project,
                        pg_container=pg_container,
                        pg_filter=pg_filter,
                        csv_dir=out_dir / "e4",
                        trial_id=f"bt3-e4b-sustained-{rep}",
                    )
                )
            e4["sustained_300_buyers_300_quota"] = {
                "trials": e4b_trials,
                "summary": _agg_series(e4b_trials, ("http_rps", "admit_202_rps", "authoritative_order_tps", "auth_internal_rpc_calls")),
            }
            results["experiments"]["E4_flash_sales"] = e4
            _save("E4")

        # ---- E5: Hotspot Scale-Out vs Whole-Stack Scale-Out ----
        if "E5_scale_out" not in results["experiments"]:
            e5: dict[str, Any] = {"read_hotspot": {}, "trade_hotspot": {}}
            for label, scale_args in (
                ("1x_all_baseline", ("--scale", "auth-api=1", "--scale", "catalog-api=1", "--scale", "inventory-api=1", "--scale", "order-api=1")),
                ("catalog_2x_only", ("--scale", "auth-api=1", "--scale", "catalog-api=2", "--scale", "inventory-api=1", "--scale", "order-api=1")),
                ("2x_all_services", ("--scale", "auth-api=2", "--scale", "catalog-api=2", "--scale", "inventory-api=2", "--scale", "order-api=2")),
            ):
                _bt3_compose("up", "-d", "--wait", *scale_args, "auth-api", "catalog-api", "inventory-api", "order-api")
                time.sleep(2.5)
                await _warmup(host, fixture["books"][0], fixture["buyer_tokens"][0])
                trials = []
                for rep in range(1, REPEATS + 1):
                    trials.append(
                        await _run_locust(
                            out_dir / "e5",
                            f"bt3-e5a-{label}-{rep}",
                            "HotspotCatalogUser",
                            base_data,
                            users=24,
                            seconds=6,
                            project=project,
                            pg_container=pg_container,
                            pg_filter=pg_filter,
                        )
                    )
                e5["read_hotspot"][label] = {"trials": trials, "summary": _agg_series(trials, ("http_rps", "p50_ms", "p95_ms", "p99_ms"))}

            for label, scale_args in (
                ("1x_trade_baseline", ("--scale", "auth-api=1", "--scale", "catalog-api=1", "--scale", "inventory-api=1", "--scale", "order-api=1")),
                ("trade_2x_only", ("--scale", "auth-api=1", "--scale", "catalog-api=1", "--scale", "inventory-api=2", "--scale", "order-api=2")),
            ):
                _bt3_compose("up", "-d", "--wait", *scale_args, "auth-api", "catalog-api", "inventory-api", "order-api")
                time.sleep(2.5)
                trials = []
                for rep in range(1, REPEATS + 1):
                    t_res = await _run_locust(
                        out_dir / "e5",
                        f"bt3-e5b-{label}-{rep}",
                        "SustainedTradeUser",
                        {**base_data, "guard": f"{run_id}-e5b-{label}-{rep}"},
                        users=24,
                        seconds=6,
                        project=project,
                        pg_container=pg_container,
                        pg_filter=pg_filter,
                    )
                    paid_cnt = t_res["outcomes"].get("order-pay 200", 0)
                    t_res["authoritative_order_tps"] = round(paid_cnt / t_res["elapsed_s"], 2)
                    trials.append(t_res)
                e5["trade_hotspot"][label] = {
                    "trials": trials,
                    "summary": _agg_series(trials, ("http_rps", "authoritative_order_tps", "p50_ms", "p95_ms", "p99_ms")),
                }

            # Reset back to 1x all
            _bt3_compose("up", "-d", "--wait", "--scale", "auth-api=1", "--scale", "catalog-api=1", "--scale", "inventory-api=1", "--scale", "order-api=1", "auth-api", "catalog-api", "inventory-api", "order-api")
            time.sleep(2.5)
            results["experiments"]["E5_scale_out"] = e5
            _save("E5")

        # ---- E6: Fault Isolation & Recovery (3 trials each) ----
        if "E6_fault_isolation" not in results["experiments"]:
            e6: dict[str, Any] = {"catalog_outage_isolation": [], "rabbitmq_outage_payment_pivot": []}
            async with httpx.AsyncClient(base_url=host, trust_env=False, timeout=8.0) as client:
                for rep in range(1, REPEATS + 1):
                    _wsl("docker", "stop", "booktrade-bt3-catalog-api-1")
                    try:
                        book_rs = await asyncio.gather(*(_safe_code(client.get("/api/v1/books/?page_size=10")) for _ in range(20)))
                        market_rs = await asyncio.gather(*(_safe_code(client.get("/api/v1/listings/?q=Perf&page_size=10")) for _ in range(20)))
                        ord_me_rs = await asyncio.gather(
                            *(
                                _safe_code(client.get("/api/v1/orders/me", headers={"Authorization": f"Bearer {fixture['buyer_tokens'][i]}"}))
                                for i in range(20)
                            )
                        )
                        ord_create_rs = await asyncio.gather(
                            *(
                                _safe_code(
                                    client.post(
                                        "/api/v1/orders/",
                                        json={"listing_uid": fixture["trade_listings"][0], "quantity": 1},
                                        headers={
                                            "Authorization": f"Bearer {fixture['buyer_tokens'][i]}",
                                            "Idempotency-Key": f"e6-catdown-{run_id}-{rep}-{i}",
                                        },
                                    )
                                )
                                for i in range(10)
                            )
                        )
                    finally:
                        t_rec = time.perf_counter()
                        _wsl("docker", "start", "booktrade-bt3-catalog-api-1")
                        while time.perf_counter() - t_rec < 30.0:
                            if await _safe_code(client.get("/health/services/catalog/ready")) == 200:
                                break
                            await asyncio.sleep(0.2)
                        rec_s = round(time.perf_counter() - t_rec, 3)

                    e6["catalog_outage_isolation"].append(
                        {
                            "trial": rep,
                            "books_availability_pct": round(sum(1 for c in book_rs if c == 200) / len(book_rs) * 100.0, 2),
                            "market_projection_availability_pct": round(sum(1 for c in market_rs if c == 200) / len(market_rs) * 100.0, 2),
                            "orders_me_availability_pct": round(sum(1 for c in ord_me_rs if c == 200) / len(ord_me_rs) * 100.0, 2),
                            "order_create_availability_pct": round(sum(1 for c in ord_create_rs if c == 201) / len(ord_create_rs) * 100.0, 2),
                            "catalog_recovery_seconds": rec_s,
                        }
                    )

                for rep in range(1, REPEATS + 1):
                    # Pre-create 10 PENDING_PAYMENT orders, then stop RabbitMQ and execute 10 Payment Pivots!
                    ords = []
                    for i in range(10):
                        r = await client.post(
                            "/api/v1/orders/",
                            json={"listing_uid": fixture["trade_listings"][0], "quantity": 1},
                            headers={
                                "Authorization": f"Bearer {fixture['buyer_tokens'][20 + i]}",
                                "Idempotency-Key": f"e6-mqdown-{run_id}-{rep}-{i}",
                            },
                        )
                        r.raise_for_status()
                        ords.append(r.json())

                    _wsl("docker", "stop", "booktrade-bt3-rabbitmq-1")
                    try:
                        import hmac
                        from hashlib import sha256

                        pay_codes = []
                        for o in ords:
                            txn_id = f"e6-txn-{o['uid']}"
                            amt = o["item"]["total_cents"]
                            sig = hmac.new(BENCH_PAY_SECRET.encode(), f"{o['uid']}:{txn_id}:{amt}".encode(), sha256).hexdigest()
                            pay_codes.append(
                                await _safe_code(
                                    client.post(
                                        "/api/v1/orders/payments/simulated",
                                        json={"order_uid": o["uid"], "txn_id": txn_id, "amount_cents": amt},
                                        headers={"X-Simulated-Payment-Signature": sig},
                                    )
                                )
                            )
                    finally:
                        t_rec = time.perf_counter()
                        _wsl("docker", "start", "booktrade-bt3-rabbitmq-1")
                        while time.perf_counter() - t_rec < 35.0:
                            rem = int(
                                _wsl(
                                    "docker", "exec", pg_container, "sh", "-c",
                                    "psql -U bt3_admin -d order_db -tAc \"SELECT count(*) FROM saga_operations WHERE settlement_state = 'PENDING_COMMIT';\""
                                ).strip() or "0"
                            )
                            if rem == 0:
                                break
                            await asyncio.sleep(0.25)
                        settle_s = round(time.perf_counter() - t_rec, 3)

                    e6["rabbitmq_outage_payment_pivot"].append(
                        {
                            "trial": rep,
                            "payment_pivot_200_pct": round(sum(1 for c in pay_codes if c == 200) / len(pay_codes) * 100.0, 2),
                            "broker_recovery_and_settlement_drain_seconds": settle_s,
                        }
                    )
            results["experiments"]["E6_fault_isolation"] = e6
            _save("E6")
    finally:
        _cleanup_bt3_benchmark_fixture(fixture)
        _wsl("rm", "-f", "/tmp/bt3-bench-overlay.yml", "/tmp/bt3-bench-nginx.conf", check=False)
        # Restore standard production compose state (FLASH_SALE_TEST_MODE=false, OTel=true) and stop cleanly
        subprocess.run([sys.executable, str(ROOT / "scripts" / "bt3_stack.py"), "up"], check=True)
        subprocess.run([sys.executable, str(ROOT / "scripts" / "bt3_stack.py"), "stop"], check=True)

    return results


# ---------------------------------------------------------------------------
# Monolith (`47f063f`) Benchmark Suite
# ---------------------------------------------------------------------------


def _stage_monolith_47f063f(*, web_cpus: str = "1.0", web_mem: str = "256m", pool_size: str = "5", max_overflow: str = "5") -> None:
    repo = _wsl_repo()
    setup_sh = f"""
set -euo pipefail
if [ ! -f /tmp/bt3-bench-mono-47f063f/compose.yml ]; then
    mkdir -p /tmp/bt3-bench-mono-47f063f
    git -c safe.directory="*" -C "{repo}" archive 47f063f | tar -x -C /tmp/bt3-bench-mono-47f063f
    sed -i -e 's/rate=80r\\/s;/rate=5000r\\/s;/' -e 's/burst=40 nodelay;/burst=1000 nodelay;/' -e 's/access_log \\/dev\\/stdout upstream_safe;/access_log off;/' \\
        /tmp/bt3-bench-mono-47f063f/deploy/nginx/nginx.conf
fi
docker tag booktrade-m5-verify-app:local booktrade-bench-mono-app:local
cat > /tmp/bt3-bench-mono.env <<'EOF'
COMPOSE_PROJECT_NAME=booktrade-bench-mono
POSTGRES_DB=booktrade_test
POSTGRES_USER=booktrade_test
POSTGRES_PASSWORD=bench_mono_pg_pass_ephemeral
DATABASE_URL=postgresql+asyncpg://booktrade_test:bench_mono_pg_pass_ephemeral@db:5432/booktrade_test
CRITICAL_REDIS_DB=15
REDIS_KEY_PREFIX=booktrade:test:bench:
JWT_SECRET=bench-mono-jwt-secret-ephemeral-32bytes-key
HTTP_PORT=18280
PROXY_SUBNET=172.30.85.0/24
PROXY_DYNAMIC_RANGE=172.30.85.128/25
PROXY_ADDRESS=172.30.85.2
FLASH_SALE_TEST_MODE=true
METRICS_ENABLED=true
DB_POOL_SIZE={pool_size}
DB_MAX_OVERFLOW={max_overflow}
EOF
cat > /tmp/bt3-bench-mono-overlay.yml <<'EOF'
services:
  db:
    mem_limit: 320m
    command: ["postgres", "-c", "max_connections=150"]
  redis-critical:
    mem_limit: 192m
  redis-cache:
    mem_limit: 96m
  web:
    cpus: {web_cpus}
    mem_limit: {web_mem}
    environment:
      SIMULATED_PAYMENT_SECRET: "{BENCH_PAY_SECRET}"
      FLASH_SALE_TEST_MODE: "true"
  worker:
    mem_limit: 384m
  dispatcher:
    mem_limit: 128m
  beat:
    mem_limit: 128m
  stream:
    mem_limit: 192m
    environment:
      FLASH_SALE_TEST_MODE: "true"
  proxy:
    mem_limit: 64m
EOF
"""
    _wsl("bash", "-lc", setup_sh)


def _mono_compose(*args: str) -> str:
    return _wsl(
        "docker",
        "compose",
        "-p",
        "booktrade-bench-mono",
        "--env-file",
        "/tmp/bt3-bench-mono.env",
        "-f",
        "/tmp/bt3-bench-mono-47f063f/compose.yml",
        "-f",
        "/tmp/bt3-bench-mono-overlay.yml",
        "--profile",
        "flash-test",
        *args,
        timeout=180.0,
    )


def _seed_monolith_fixture(run_id: str) -> dict[str, Any]:
    seed_py = """
import asyncio, json, sys
from hashlib import md5
from uuid import UUID, uuid4
from sqlalchemy import text
from src.auth.utils import issue_session_tokens
from src.db.main import async_engine
from src.db.models import User

async def main(run_id, book_count):
    seller = {"uid": str(uuid4()), "username": f"s{run_id[:7]}", "email": f"s-{run_id}@bench.local"}
    buyers = [
        {"uid": str(uuid4()), "username": f"b{i:04d}{run_id[:3]}", "email": f"b-{run_id}-{i}@bench.local"}
        for i in range(1000)
    ]
    trade_listings = [str(uuid4()) for _ in range(20)]
    race_listings = [str(uuid4()) for _ in range(3)]
    flash_listings = [str(uuid4()) for _ in range(8)]
    books = [str(UUID(md5(f"{run_id}-{i}".encode()).hexdigest())) for i in range(1, int(book_count) + 1)]

    async with async_engine.begin() as conn:
        await conn.execute(
            text(
                "INSERT INTO users (uid, username, email, first_name, last_name, role, is_verified, password_hash, created_at, update_at) "
                "VALUES (CAST(:uid AS uuid), :username, :email, 'Bench', 'User', 'user', true, 'bench-disabled', now(), now())"
            ),
            [seller, *buyers],
        )
        await conn.execute(
            text(
                "INSERT INTO books (uid, user_uid, title, author, publisher, published_date, published_date_precision, "
                "page_count, language, created_at, update_at) "
                "SELECT md5(:run || '-' || CAST(n AS text))::uuid, CAST(:seller AS uuid), 'Perf catalog ' || n, "
                "'Perf Author', 'Benchmark', DATE '2020-01-01', 'day', 120, 'zh', "
                "clock_timestamp() - n * interval '1 second', clock_timestamp() "
                "FROM generate_series(1, CAST(:cnt AS integer)) AS seed(n)"
            ),
            {"run": run_id, "seller": seller["uid"], "cnt": int(book_count)},
        )
        for idx, luid in enumerate(trade_listings):
            await conn.execute(
                text(
                    "INSERT INTO listings (uid, book_uid, seller_uid, price_cents, condition, stock, reserved_stock, flash_stock, status, created_at, update_at) "
                    "VALUES (CAST(:uid AS uuid), CAST(:buid AS uuid), CAST(:seller AS uuid), 1200, 'GOOD', 5000, 0, 0, 'ACTIVE', now(), now())"
                ),
                {"uid": luid, "buid": str(UUID(md5(f"{run_id}-{idx + 1}".encode()).hexdigest())), "seller": seller["uid"]},
            )
        for idx, luid in enumerate(race_listings):
            await conn.execute(
                text(
                    "INSERT INTO listings (uid, book_uid, seller_uid, price_cents, condition, stock, reserved_stock, flash_stock, status, created_at, update_at) "
                    "VALUES (CAST(:uid AS uuid), CAST(:buid AS uuid), CAST(:seller AS uuid), 1200, 'GOOD', 10, 0, 0, 'ACTIVE', now(), now())"
                ),
                {"uid": luid, "buid": str(UUID(md5(f"{run_id}-{30 + idx}".encode()).hexdigest())), "seller": seller["uid"]},
            )
        for idx, luid in enumerate(flash_listings):
            stock = 100 if idx < 4 else 300
            await conn.execute(
                text(
                    "INSERT INTO listings (uid, book_uid, seller_uid, price_cents, condition, stock, reserved_stock, flash_stock, status, created_at, update_at) "
                    "VALUES (CAST(:uid AS uuid), CAST(:buid AS uuid), CAST(:seller AS uuid), 999, 'GOOD', :stock, 0, 0, 'ACTIVE', now(), now())"
                ),
                {"uid": luid, "buid": str(UUID(md5(f"{run_id}-{50 + idx}".encode()).hexdigest())), "seller": seller["uid"], "stock": stock},
            )
    await async_engine.dispose()

    seller_tok = issue_session_tokens(User(uid=UUID(seller["uid"]), username=seller["username"], email=seller["email"], first_name="B", last_name="S", role="user", is_verified=True, password_hash="bench-disabled"))["access_token"]
    buyer_toks = [
        issue_session_tokens(User(uid=UUID(b["uid"]), username=b["username"], email=b["email"], first_name="B", last_name="U", role="user", is_verified=True, password_hash="bench-disabled"))["access_token"]
        for b in buyers
    ]
    print(json.dumps({
        "seller": seller, "buyers": buyers, "seller_token": seller_tok, "buyer_tokens": buyer_toks,
        "books": books[:200], "trade_listings": trade_listings, "race_listings": race_listings, "flash_listings": flash_listings
    }))

asyncio.run(main(sys.argv[1], sys.argv[2]))
"""
    raw = _wsl("docker", "exec", "-i", "booktrade-bench-mono-web-1", "python", "-c", seed_py, run_id, str(BOOK_COUNT))
    return json.loads(raw.strip().splitlines()[-1])


async def run_monolith_suite(out_root: Path) -> dict[str, Any]:
    # Ensure BT3 stacks are stopped before running Monolith benchmarks
    subprocess.run([sys.executable, str(ROOT / "scripts" / "bt3_stack.py"), "stop"], check=True)
    subprocess.run([sys.executable, str(ROOT / "scripts" / "bt3_demo.py"), "stop"], check=True)

    out_dir = out_root / "monolith"
    out_dir.mkdir(parents=True, exist_ok=True)
    host = "http://127.0.0.1:18280"
    project = "booktrade-bench-mono"
    pg_container = "booktrade-bench-mono-db-1"
    pg_filter = "usename = 'booktrade_test'"

    _stage_monolith_47f063f(web_cpus="1.0", web_mem="256m", pool_size="5", max_overflow="5")
    _mono_compose("up", "-d", "--wait", "--remove-orphans")

    run_id = uuid4().hex[:10]
    fixture = _seed_monolith_fixture(run_id)
    res_file = out_dir / "monolith-results.json"
    if res_file.exists():
        results: dict[str, Any] = json.loads(res_file.read_text(encoding="utf-8"))
    else:
        results = {"stack": "monolith_47f063f", "experiments": {}}

    def _save(stage: str) -> None:
        print(f"[MONOLITH] Completed {stage} -> saving monolith-results.json", flush=True)
        (out_dir / "monolith-results.json").write_text(json.dumps(results, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    try:
        base_data = {
            "host": host,
            "guard": run_id,
            "books": fixture["books"],
            "tokens": fixture["buyer_tokens"][:50],
            "buyer": f"Bearer {fixture['buyer_tokens'][0]}",
            "trade_listings": fixture["trade_listings"],
            "listings": {
                "browse": fixture["trade_listings"][0],
                "race": fixture["race_listings"][0],
                "idempotency": fixture["trade_listings"][1],
            },
            "payment_secret": BENCH_PAY_SECRET,
            "pay_orders": True,
        }

        # ---- E1: Default (1x web 256m / 1.0 CPU) vs Equal-4Core (4x web 160m=640m / 4.0 CPU / 32 PG pool) ----
        e1: dict[str, Any] = {}
        await _warmup(host, fixture["books"][0], fixture["buyer_tokens"][0])
        def_trials = []
        for rep in range(1, REPEATS + 1):
            def_trials.append(
                await _run_locust(
                    out_dir / "e1",
                    f"mono-e1-default-1x-{rep}",
                    "MixedArchUser",
                    base_data,
                    users=16,
                    seconds=6,
                    project=project,
                    pg_container=pg_container,
                    pg_filter=pg_filter,
                )
            )
        e1["default_1web_256m"] = {"trials": def_trials, "summary": _agg_series(def_trials, ("http_rps", "p50_ms", "p95_ms", "p99_ms", "error_rate_pct"))}

        _stage_monolith_47f063f(web_cpus="1.0", web_mem="160m", pool_size="4", max_overflow="4")
        _mono_compose("up", "-d", "--wait", "--scale", "web=4", "web", "proxy")
        time.sleep(2.5)
        await _warmup(host, fixture["books"][0], fixture["buyer_tokens"][0])
        eq4_trials = []
        for rep in range(1, REPEATS + 1):
            eq4_trials.append(
                await _run_locust(
                    out_dir / "e1",
                    f"mono-e1-equal-4x-{rep}",
                    "MixedArchUser",
                    base_data,
                    users=16,
                    seconds=6,
                    project=project,
                    pg_container=pg_container,
                    pg_filter=pg_filter,
                )
            )
        e1["equal_4web_640m"] = {"trials": eq4_trials, "summary": _agg_series(eq4_trials, ("http_rps", "p50_ms", "p95_ms", "p99_ms", "error_rate_pct"))}
        results["experiments"]["E1_arch_overhead"] = e1
        _save("E1")

        # Restore default 1x web (256m / 1.0 CPU) for E2-E4
        _stage_monolith_47f063f(web_cpus="1.0", web_mem="256m", pool_size="5", max_overflow="5")
        _mono_compose("up", "-d", "--wait", "--scale", "web=1", "web", "proxy")
        time.sleep(2.0)
        await _warmup(host, fixture["books"][0], fixture["buyer_tokens"][0])

        # ---- E2: Cache Hit, PG Direct Read, Cache Outage Bounded ----
        e2: dict[str, Any] = {}
        hot_trials = []
        for rep in range(1, REPEATS + 1):
            await _warmup(host, fixture["books"][0], fixture["buyer_tokens"][0])
            hot_trials.append(
                await _run_locust(
                    out_dir / "e2",
                    f"mono-e2-cache-hit-{rep}",
                    "HotUser",
                    base_data,
                    users=16,
                    seconds=5,
                    project=project,
                    pg_container=pg_container,
                    pg_filter=pg_filter,
                )
            )
        e2["cache_hit"] = {"trials": hot_trials, "summary": _agg_series(hot_trials, ("http_rps", "p50_ms", "p95_ms", "p99_ms"))}

        pg_trials = []
        for rep in range(1, REPEATS + 1):
            _clear_redis_prefix("booktrade-bench-mono-redis-cache-1", "booktrade:test:bench:*")
            pg_trials.append(
                await _run_locust(
                    out_dir / "e2",
                    f"mono-e2-pg-direct-{rep}",
                    "PGDirectReadUser",
                    {**base_data, "profile": "detail-cold"},
                    users=16,
                    seconds=5,
                    project=project,
                    pg_container=pg_container,
                    pg_filter=pg_filter,
                )
            )
        e2["pg_direct"] = {"trials": pg_trials, "summary": _agg_series(pg_trials, ("http_rps", "p50_ms", "p95_ms", "p99_ms"))}

        fault_cache_trials = []
        _wsl("docker", "stop", "booktrade-bench-mono-redis-cache-1")
        try:
            for rep in range(1, REPEATS + 1):
                fault_cache_trials.append(
                    await _run_locust(
                        out_dir / "e2",
                        f"mono-e2-cache-outage-bounded-{rep}",
                        "PGDirectReadUser",
                        {**base_data, "profile": "detail-fault-bound"},
                        users=24,
                        seconds=5,
                        project=project,
                        pg_container=pg_container,
                        pg_filter=pg_filter,
                    )
                )
        finally:
            _wsl("docker", "start", "booktrade-bench-mono-redis-cache-1")
            time.sleep(2.0)
        e2["cache_outage_bounded"] = {
            "trials": fault_cache_trials,
            "summary": _agg_series(fault_cache_trials, ("http_rps", "p50_ms", "p95_ms", "p99_ms")),
        }
        results["experiments"]["E2_cache_and_origin"] = e2
        _save("E2")

        # ---- E3: Sustained Local-TX Trade (E3a) + Finite-Stock Race (E3b) ----
        e3: dict[str, Any] = {}
        e3a_trials = []
        for rep in range(1, REPEATS + 1):
            t_res = await _run_locust(
                out_dir / "e3",
                f"mono-e3a-sustained-local-{rep}",
                "SustainedTradeUser",
                {**base_data, "guard": f"{run_id}-e3a-{rep}"},
                users=16,
                seconds=6,
                project=project,
                pg_container=pg_container,
                pg_filter=pg_filter,
            )
            paid_cnt = t_res["outcomes"].get("order-pay 200", 0)
            t_res["paid_orders"] = paid_cnt
            t_res["authoritative_order_tps"] = round(paid_cnt / t_res["elapsed_s"], 2)
            e3a_trials.append(t_res)
        e3["sustained_local_tx_create_and_pay"] = {
            "trials": e3a_trials,
            "summary": _agg_series(e3a_trials, ("http_rps", "authoritative_order_tps", "p50_ms", "p95_ms", "p99_ms")),
        }

        e3b_trials = []
        for rep in range(1, REPEATS + 1):
            race_luid = fixture["race_listings"][rep - 1]
            e3b_trials.append(
                await _run_locust(
                    out_dir / "e3",
                    f"mono-e3b-finite-race-{rep}",
                    "PlaceUser",
                    {**base_data, "listings": {**base_data["listings"], "race": race_luid}},
                    users=100,
                    seconds=20,
                    contenders=100,
                    project=project,
                    pg_container=pg_container,
                    pg_filter=pg_filter,
                )
            )
        e3["finite_stock_100_race_for_10"] = {
            "trials": e3b_trials,
            "summary": _agg_series(e3b_trials, ("http_rps", "p50_ms", "p95_ms", "p99_ms")),
        }
        results["experiments"]["E3_ordinary_local_tx"] = e3
        _save("E3")

        # ---- E4: Monolith Flash Sale Sold-Out (1000/100) vs Sustained (300/300) ----
        e4: dict[str, Any] = {}
        e4a_trials = []
        for rep in range(1, REPEATS + 1):
            e4a_trials.append(
                await _run_flash_burst_trial(
                    host=host,
                    seller_token=fixture["seller_token"],
                    buyer_tokens=fixture["buyer_tokens"][:1000],
                    listing_uid=fixture["flash_listings"][rep - 1],
                    quota=100,
                    concurrency=24,
                    is_bt3=False,
                    project=project,
                    pg_container=pg_container,
                    pg_filter=pg_filter,
                    csv_dir=out_dir / "e4",
                    trial_id=f"mono-e4a-soldout-{rep}",
                )
            )
        e4["sold_out_1000_buyers_100_quota"] = {
            "trials": e4a_trials,
            "summary": _agg_series(e4a_trials, ("http_rps", "admit_202_rps", "authoritative_order_tps")),
        }

        e4b_trials = []
        for rep in range(1, REPEATS + 1):
            e4b_trials.append(
                await _run_flash_burst_trial(
                    host=host,
                    seller_token=fixture["seller_token"],
                    buyer_tokens=fixture["buyer_tokens"][:300],
                    listing_uid=fixture["flash_listings"][4 + rep - 1],
                    quota=300,
                    concurrency=24,
                    is_bt3=False,
                    project=project,
                    pg_container=pg_container,
                    pg_filter=pg_filter,
                    csv_dir=out_dir / "e4",
                    trial_id=f"mono-e4b-sustained-{rep}",
                )
            )
        e4["sustained_300_buyers_300_quota"] = {
            "trials": e4b_trials,
            "summary": _agg_series(e4b_trials, ("http_rps", "admit_202_rps", "authoritative_order_tps")),
        }
        results["experiments"]["E4_flash_sales"] = e4
        _save("E4")

        # ---- E5: Monolith Whole-App Scale-Out (1x web vs 2x web) ----
        e5: dict[str, Any] = {"read_scale": {}, "trade_scale": {}}
        for replicas in (1, 2):
            _mono_compose("up", "-d", "--wait", "--scale", f"web={replicas}", "web")
            time.sleep(2.5)
            await _warmup(host, fixture["books"][0], fixture["buyer_tokens"][0])
            r_trials = []
            for rep in range(1, REPEATS + 1):
                r_trials.append(
                    await _run_locust(
                        out_dir / "e5",
                        f"mono-e5a-web{replicas}-{rep}",
                        "HotspotCatalogUser",
                        base_data,
                        users=24,
                        seconds=6,
                        project=project,
                        pg_container=pg_container,
                        pg_filter=pg_filter,
                    )
                )
            e5["read_scale"][f"web_{replicas}x"] = {"trials": r_trials, "summary": _agg_series(r_trials, ("http_rps", "p50_ms", "p95_ms", "p99_ms"))}

            t_trials = []
            for rep in range(1, REPEATS + 1):
                tr = await _run_locust(
                    out_dir / "e5",
                    f"mono-e5b-web{replicas}-{rep}",
                    "SustainedTradeUser",
                    {**base_data, "guard": f"{run_id}-e5b-w{replicas}-{rep}"},
                    users=24,
                    seconds=6,
                    project=project,
                    pg_container=pg_container,
                    pg_filter=pg_filter,
                )
                tr["authoritative_order_tps"] = round(tr["outcomes"].get("order-pay 200", 0) / tr["elapsed_s"], 2)
                t_trials.append(tr)
            e5["trade_scale"][f"web_{replicas}x"] = {
                "trials": t_trials,
                "summary": _agg_series(t_trials, ("http_rps", "authoritative_order_tps", "p50_ms", "p95_ms", "p99_ms")),
            }

        _mono_compose("up", "-d", "--wait", "--scale", "web=1", "web")
        results["experiments"]["E5_scale_out"] = e5
        _save("E5")

        # ---- E6: Monolith Fault Isolation (Single-process crash takes down 100% of modules!) ----
        e6: dict[str, Any] = {"single_api_outage_blast_radius": []}
        async with httpx.AsyncClient(base_url=host, trust_env=False, timeout=5.0) as client:
            for rep in range(1, REPEATS + 1):
                _wsl("docker", "stop", "booktrade-bench-mono-web-1")
                try:
                    book_rs = await asyncio.gather(*(_safe_code(client.get("/api/v1/books/?page_size=10")) for _ in range(15)))
                    market_rs = await asyncio.gather(*(_safe_code(client.get("/api/v1/listings/?q=Perf&page_size=10")) for _ in range(15)))
                    ord_me_rs = await asyncio.gather(
                        *(
                            _safe_code(client.get("/api/v1/orders/me", headers={"Authorization": f"Bearer {fixture['buyer_tokens'][i]}"}))
                            for i in range(15)
                        )
                    )
                finally:
                    t_rec = time.perf_counter()
                    _wsl("docker", "start", "booktrade-bench-mono-web-1")
                    while time.perf_counter() - t_rec < 30.0:
                        if await _safe_code(client.get("/health/ready")) == 200:
                            break
                        await asyncio.sleep(0.2)
                    rec_s = round(time.perf_counter() - t_rec, 3)
                e6["single_api_outage_blast_radius"].append(
                    {
                        "trial": rep,
                        "books_availability_pct": round(sum(1 for c in book_rs if c == 200) / len(book_rs) * 100.0, 2),
                        "market_availability_pct": round(sum(1 for c in market_rs if c == 200) / len(market_rs) * 100.0, 2),
                        "orders_me_availability_pct": round(sum(1 for c in ord_me_rs if c == 200) / len(ord_me_rs) * 100.0, 2),
                        "monolith_recovery_seconds": rec_s,
                    }
                )
        results["experiments"]["E6_fault_isolation"] = e6
        _save("E6")
    finally:
        # Cleanly remove ONLY the ephemeral booktrade-bench-mono containers, volumes, and /tmp staging
        _mono_compose("down", "-v", "--remove-orphans")
        _wsl("docker", "rmi", "booktrade-bench-mono-app:local", check=False)
        _wsl("rm", "-rf", "/tmp/bt3-bench-mono-47f063f", "/tmp/bt3-bench-mono.env", "/tmp/bt3-bench-mono-overlay.yml", "/tmp/bt3-bench-mono-nginx.conf", check=False)

    return results


def build_combined_summary(out_root: Path) -> dict[str, Any]:
    bt3 = json.loads((out_root / "bt3" / "bt3-results.json").read_text(encoding="utf-8"))
    mono = json.loads((out_root / "monolith" / "monolith-results.json").read_text(encoding="utf-8"))
    m5_recheck = json.loads((out_root / "m5-optimization-recheck.json").read_text(encoding="utf-8"))

    summary = {
        "recorded_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "baseline_monolith_commit": "47f063fbd25d38f632bd9702ff94d8e5803613dd",
        "m5_optimization_recheck": m5_recheck,
        "E1_overall_architecture": {
            "monolith_default_1web": mono["experiments"]["E1_arch_overhead"]["default_1web_256m"]["summary"],
            "bt3_default_4svc_otel_on": bt3["experiments"]["E1_arch_overhead"]["default_4svc_otel_on"]["summary"],
            "monolith_equal_4web_640m": mono["experiments"]["E1_arch_overhead"]["equal_4web_640m"]["summary"],
            "bt3_equal_4svc_640m_otel_off": bt3["experiments"]["E1_arch_overhead"]["equal_4core_640m_otel_off"]["summary"],
            "bt3_equal_1core_total_capped": bt3["experiments"]["E1_arch_overhead"]["equal_1core_total_capped"]["summary"],
        },
        "E2_cache_and_origin": {
            "monolith": {k: v["summary"] for k, v in mono["experiments"]["E2_cache_and_origin"].items()},
            "bt3": {k: v["summary"] for k, v in bt3["experiments"]["E2_cache_and_origin"].items()},
        },
        "E3_ordinary_transactions": {
            "monolith_sustained": mono["experiments"]["E3_ordinary_local_tx"]["sustained_local_tx_create_and_pay"]["summary"],
            "bt3_sustained_saga": bt3["experiments"]["E3_ordinary_saga"]["sustained_saga_create_and_pay"]["summary"],
            "monolith_finite_race": mono["experiments"]["E3_ordinary_local_tx"]["finite_stock_100_race_for_10"]["summary"],
            "bt3_finite_race": bt3["experiments"]["E3_ordinary_saga"]["finite_stock_100_race_for_10"]["summary"],
            "bt3_timeout_202_recovery": bt3["experiments"]["E3_ordinary_saga"]["timeout_202_fallback_and_convergence"]["summary"],
        },
        "E4_flash_sales": {
            "monolith_sold_out_1000_100": mono["experiments"]["E4_flash_sales"]["sold_out_1000_buyers_100_quota"]["summary"],
            "bt3_sold_out_1000_100": bt3["experiments"]["E4_flash_sales"]["sold_out_1000_buyers_100_quota"]["summary"],
            "monolith_sustained_300_300": mono["experiments"]["E4_flash_sales"]["sustained_300_buyers_300_quota"]["summary"],
            "bt3_sustained_300_300": bt3["experiments"]["E4_flash_sales"]["sustained_300_buyers_300_quota"]["summary"],
        },
        "E5_scale_out": {
            "monolith_read": {k: v["summary"] for k, v in mono["experiments"]["E5_scale_out"]["read_scale"].items()},
            "bt3_read_hotspot": {k: v["summary"] for k, v in bt3["experiments"]["E5_scale_out"]["read_hotspot"].items()},
            "monolith_trade": {k: v["summary"] for k, v in mono["experiments"]["E5_scale_out"]["trade_scale"].items()},
            "bt3_trade_hotspot": {k: v["summary"] for k, v in bt3["experiments"]["E5_scale_out"]["trade_hotspot"].items()},
        },
        "E6_fault_isolation": {
            "monolith": mono["experiments"]["E6_fault_isolation"],
            "bt3": bt3["experiments"]["E6_fault_isolation"],
        },
    }
    (out_root / "matrix-summary.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--suite", choices=("bt3", "monolith", "summarize", "all"), required=True)
    parser.add_argument("--output", type=Path, default=ROOT / "docs" / "performance" / "bt3-m6-raw")
    args = parser.parse_args()
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=True)

    if args.suite in ("bt3", "all"):
        asyncio.run(run_bt3_suite(out))
    if args.suite in ("monolith", "all"):
        asyncio.run(run_monolith_suite(out))
    if args.suite in ("summarize", "all"):
        s = build_combined_summary(out)
        print(json.dumps(s, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
