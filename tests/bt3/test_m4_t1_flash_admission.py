"""BT3-M4-T1 verification: Inventory high-concurrency flash admission, zero Auth HTTP RPC,
PREPARING (503) vs QUEUED (202) vs PROCESSING (202) state separation, repair.lua,
atomic PG reservation + flash.stock_reserved.v1 Outbox commit before XACK, crash recovery,
and default fail-closed gate.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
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


def _run(cmd: list[str], *, check: bool = True, input_text: str | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        input=input_text,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
        check=check,
    )


def _stack_live() -> bool:
    try:
        return (
            httpx.get(f"{GATEWAY_URL}/api/v1/listings/", timeout=1.5).headers.get("x-service-name") == "inventory"
            and httpx.get(f"{GATEWAY_URL}/api/v1/orders/me", timeout=1.5).headers.get("x-service-name") == "order"
        )
    except Exception:
        return False


pytestmark = pytest.mark.skipif(not _stack_live(), reason="booktrade-bt3 4-service stack is not live")


def _pg_exec(role: str, db: str, pw_var: str, sql: str, *, check: bool = True) -> subprocess.CompletedProcess[str]:
    script = (
        f'. /home/panda/.booktrade-bt3.env && '
        f'docker exec -i -e PGPASSWORD="${pw_var}" booktrade-bt3-postgres-1 '
        f'psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -U {role} -d {db} -t -A'
    )
    return _run([*WSL, "sh", "-c", script], input_text=sql, check=check)


def _compose(*args: str, extra_env: str = "") -> subprocess.CompletedProcess[str]:
    repo = _run([*WSL, "wslpath", "-a", ROOT.as_posix()]).stdout.strip()
    env_prefix = f"{extra_env} " if extra_env else ""
    cmd = (
        f"{env_prefix}docker compose -p booktrade-bt3 "
        f"--env-file /home/panda/.booktrade-bt3.env "
        f"-f {repo}/deploy/bt3/compose.bt3.yml "
        + " ".join(args)
    )
    return _run([*WSL, "sh", "-c", cmd])


def _wait_healthy(container: str, timeout: float = 40.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        r = _run([*WSL, "docker", "inspect", "-f", "{{.State.Health.Status}}", container], check=False)
        if r.returncode == 0 and r.stdout.strip() == "healthy":
            return
        time.sleep(0.5)
    raise AssertionError(f"{container} did not become healthy within {timeout}s")


def _exec_in_inventory(container: str, py_code: str, *, env_args: list[str] | None = None) -> dict:
    cmd = [*WSL, "docker", "exec", "-i", *(env_args or []), container, "python", "-"]
    res = _run(cmd, input_text=py_code, check=False)
    assert res.returncode == 0, f"Container script failed:\nSTDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}"
    lines = [line.strip() for line in res.stdout.splitlines() if line.strip()]
    assert lines, f"No output from container script. STDERR:\n{res.stderr}"
    return json.loads(lines[-1])


def _auth_token_helper(uid: str, kind: str = "verify") -> str:
    py = f'import json; from uuid import UUID; from services.auth.security import create_email_token; print(json.dumps({{"t": create_email_token(UUID("{uid}"), "{kind}")}}))'
    res = _run([*WSL, "docker", "exec", "-i", "booktrade-bt3-auth-api-1", "python", "-"], input_text=py)
    return json.loads(res.stdout.strip().splitlines()[-1])["t"]


def _signup_verified(client: httpx.Client, prefix: str, *, role: str = "user") -> dict:
    tag = uuid4().hex[:5]
    email = f"{prefix}-{tag}@example.org"
    username = f"{prefix[:2]}{tag}"
    password = "M4T1FlashPass123!"
    r = client.post(
        "/api/v1/auth/signup",
        json={"email": email, "username": username, "first_name": "Fl", "last_name": "Ash", "password": password},
    )
    assert r.status_code == 201, r.text
    uid = r.json()["user"]["uid"]
    assert client.get(f"/api/v1/auth/verify/{_auth_token_helper(uid)}").status_code == 200
    if role != "user":
        _pg_exec("bt3_auth", "auth_db", "BT3_AUTH_DB_PASSWORD", f"UPDATE users SET role='{role}' WHERE uid='{uid}';")
    lr = client.post("/api/v1/auth/login", json={"email": email, "password": password})
    assert lr.status_code == 200, lr.text
    tok = lr.json()["access_token"]
    return {"uid": uid, "headers": {"Authorization": f"Bearer {tok}"}, "token": tok}


def _create_book_and_listing(client: httpx.Client, seller: dict, *, stock: int = 10, price_cents: int = 2500) -> tuple[str, str]:
    tag = uuid4().hex[:6]
    b = client.post(
        "/api/v1/books/",
        headers=seller["headers"],
        json={
            "title": f"M4T1 Flash Book {tag}",
            "author": "Flash Author",
            "publisher": "Flash Press",
            "published_date": "2024-06-01",
            "page_count": 180,
            "language": "en",
        },
    )
    assert b.status_code == 201, b.text
    book_uid = b.json()["uid"]
    for _ in range(40):
        cnt = _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"SELECT count(*) FROM book_catalog_projection WHERE book_uid='{book_uid}';",
        ).stdout.strip()
        if cnt == "1":
            break
        time.sleep(0.15)
    lst = client.post(
        "/api/v1/listings/",
        headers=seller["headers"],
        json={"book_uid": book_uid, "price_cents": price_cents, "stock": stock},
    )
    assert lst.status_code == 201, lst.text
    return book_uid, lst.json()["uid"]


def _cleanup(*, users: list[str], books: list[str], activities: list[str] = ()) -> None:
    if activities:
        ja = ", ".join(f"'{a}'" for a in activities)
        _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"DELETE FROM flash_requests WHERE activity_uid IN ({ja});"
            f"DELETE FROM inventory_reservations WHERE activity_uid IN ({ja});"
            f"DELETE FROM flash_activities WHERE uid IN ({ja});"
            f"DELETE FROM outbox_events;",
            check=False,
        )
    if books:
        jb = ", ".join(f"'{b}'" for b in books)
        _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"DELETE FROM inventory_reservations WHERE listing_uid IN (SELECT uid FROM listings WHERE book_uid IN ({jb}));"
            f"DELETE FROM flash_requests WHERE activity_uid IN (SELECT uid FROM flash_activities WHERE listing_uid IN (SELECT uid FROM listings WHERE book_uid IN ({jb})));"
            f"DELETE FROM flash_activities WHERE listing_uid IN (SELECT uid FROM listings WHERE book_uid IN ({jb}));"
            f"DELETE FROM listings WHERE book_uid IN ({jb});"
            f"DELETE FROM book_catalog_projection WHERE book_uid IN ({jb});",
            check=False,
        )
        _pg_exec(
            "bt3_catalog",
            "catalog_db",
            "BT3_CATALOG_DB_PASSWORD",
            f"DELETE FROM books WHERE uid IN ({jb}); DELETE FROM outbox_events;",
            check=False,
        )
    if users:
        ju = ", ".join(f"'{u}'" for u in users)
        _pg_exec("bt3_inventory", "inventory_db", "BT3_INVENTORY_DB_PASSWORD", f"DELETE FROM seller_projection WHERE user_uid IN ({ju});", check=False)
        _pg_exec("bt3_auth", "auth_db", "BT3_AUTH_DB_PASSWORD", f"DELETE FROM users WHERE uid IN ({ju}); DELETE FROM outbox_events;", check=False)


def test_default_fail_closed_gate_and_isolated_mode_guard():
    """Verify default deployment keeps flash writes closed (404) & isolated_mode rejects unsafe targets."""
    users: list[str] = []
    with httpx.Client(base_url=GATEWAY_URL, timeout=5.0) as client:
        try:
            cap = client.get("/api/v1/flash-sales/capabilities")
            assert cap.status_code == 200 and cap.json() == {"test_purchases": False}
            pub = client.get("/api/v1/flash-sales/")
            assert pub.status_code == 200 and pub.headers.get("x-service-name") == "inventory"

            user = _signup_verified(client, "m4g")
            users.append(user["uid"])
            fake_act = str(uuid4())
            assert client.post("/api/v1/flash-sales/", headers=user["headers"], json={
                "listing_uid": str(uuid4()), "price_cents": 500, "quota": 1,
                "starts_at": (datetime.now(UTC) - timedelta(minutes=1)).isoformat(),
                "ends_at": (datetime.now(UTC) + timedelta(minutes=10)).isoformat(),
            }).status_code == 404
            assert client.post(f"/api/v1/flash-sales/{fake_act}/activate", headers=user["headers"]).status_code == 404
            assert client.post(
                f"/api/v1/flash-sales/{fake_act}/purchase",
                headers={**user["headers"], "Idempotency-Key": "k1", "X-Flash-Generation": "1"},
                json={},
            ).status_code == 404
            assert client.post(f"/api/v1/flash-sales/{fake_act}/purchase/pg", headers=user["headers"]).status_code == 404
            assert client.get(f"/api/v1/flash-sales/requests/{fake_act}.{uuid4()}", headers=user["headers"]).status_code == 404
            assert client.post(f"/api/v1/flash-sales/{fake_act}/close", headers=user["headers"]).status_code == 404
            assert client.get(f"/api/v1/flash-sales/{fake_act}/reconciliation", headers=user["headers"]).status_code == 404

            # Verify isolated_mode() rejects non-BT3 database / prefix / dual flags inside container.
            guard_py = """
import json
from services.inventory.config import get_settings
from services.inventory.flash.runtime import isolated_mode
s = get_settings()
checks = {"default_false": isolated_mode()}
orig_test, orig_demo, orig_db, orig_pfx = s.FLASH_SALE_TEST_MODE, s.FLASH_SALE_DEMO_MODE, s.DATABASE_URL, s.REDIS_KEY_PREFIX
try:
    s.FLASH_SALE_TEST_MODE = True
    checks["bt3_isolated_true"] = isolated_mode()
    s.DATABASE_URL = "postgresql+asyncpg://prod:pw@prod-db:5432/booktrade"
    checks["wrong_db_false"] = isolated_mode()
    s.DATABASE_URL = orig_db
    s.REDIS_KEY_PREFIX = "prod:"
    checks["wrong_prefix_false"] = isolated_mode()
    s.REDIS_KEY_PREFIX = orig_pfx
    s.FLASH_SALE_DEMO_MODE = True
    checks["both_flags_false"] = isolated_mode()
finally:
    s.FLASH_SALE_TEST_MODE, s.FLASH_SALE_DEMO_MODE, s.DATABASE_URL, s.REDIS_KEY_PREFIX = orig_test, orig_demo, orig_db, orig_pfx
print(json.dumps(checks))
"""
            res = _exec_in_inventory("booktrade-bt3-inventory-api-1", guard_py)
            assert res == {
                "default_false": False,
                "bt3_isolated_true": True,
                "wrong_db_false": False,
                "wrong_prefix_false": False,
                "both_flags_false": False,
            }, res
        finally:
            _cleanup(users=users, books=[])


def test_zero_auth_rpc_admission_status_separation_repair_and_stream_crash_recovery():
    """Verify opt-in live gateway flash admission with auth-api STOPPED (0 Auth RPC),
    PREPARING (503) vs QUEUED (202) vs PROCESSING (202), repair.lua, and StreamConsumer
    atomic PG reservation + Outbox commit before XACK & crash recovery.
    """
    users: list[str] = []
    books: list[str] = []
    activities: list[str] = []
    redis_cleanup_keys: list[str] = []

    # Temporarily enable opt-in BT3_FLASH_SALE_TEST_MODE=true on inventory-api and pause inventory-worker
    # so we can assert every single state transition deterministically!
    _compose("up", "-d", "--no-deps", "inventory-api", extra_env="BT3_FLASH_SALE_TEST_MODE=true")
    _wait_healthy("booktrade-bt3-inventory-api-1")
    _run([*WSL, "docker", "stop", "booktrade-bt3-inventory-worker-1"])

    try:
        with httpx.Client(base_url=GATEWAY_URL, timeout=10.0) as client:
            assert client.get("/api/v1/flash-sales/capabilities").json() == {"test_purchases": True}

            seller = _signup_verified(client, "m4s")
            b1 = _signup_verified(client, "m4a")
            b2 = _signup_verified(client, "m4b")
            b3 = _signup_verified(client, "m4c")
            b4 = _signup_verified(client, "m4d")
            admin = _signup_verified(client, "m4adm", role="admin")
            users.extend([seller["uid"], b1["uid"], b2["uid"], b3["uid"], b4["uid"], admin["uid"]])

            book_uid, listing_uid = _create_book_and_listing(client, seller, stock=10, price_cents=2500)
            books.append(book_uid)

            now = datetime.now(UTC)
            # PG_TEST creation must be rejected (409) and /purchase/pg stays 404.
            r_pg = client.post(
                "/api/v1/flash-sales/",
                headers=seller["headers"],
                json={
                    "listing_uid": listing_uid,
                    "admission_mode": "PG_TEST",
                    "price_cents": 1200,
                    "quota": 2,
                    "starts_at": (now - timedelta(minutes=1)).isoformat(),
                    "ends_at": (now + timedelta(minutes=20)).isoformat(),
                },
            )
            assert r_pg.status_code == 409, r_pg.text

            # Create REDIS flash activity with quota=3 (stock 10 -> 7, flash_stock 0 -> 3).
            r_act = client.post(
                "/api/v1/flash-sales/",
                headers=seller["headers"],
                json={
                    "listing_uid": listing_uid,
                    "admission_mode": "REDIS",
                    "price_cents": 1200,
                    "quota": 3,
                    "starts_at": (now - timedelta(minutes=1)).isoformat(),
                    "ends_at": (now + timedelta(minutes=20)).isoformat(),
                },
            )
            assert r_act.status_code == 201, r_act.text
            act_uid = r_act.json()["uid"]
            activities.append(act_uid)
            redis_cleanup_keys.extend([
                f"booktrade:bt3:flash:{{{act_uid}}}:1:ledger",
                f"booktrade:bt3:flash:{{{act_uid}}}:1:stream",
            ])

            lst_now = _pg_exec(
                "bt3_inventory",
                "inventory_db",
                "BT3_INVENTORY_DB_PASSWORD",
                f"SELECT stock || ':' || flash_stock FROM listings WHERE uid='{listing_uid}';",
            ).stdout.strip()
            assert lst_now == "7:3", lst_now

            # Activate -> warms Redis ledger & Stream group.
            r_open = client.post(f"/api/v1/flash-sales/{act_uid}/activate", headers=seller["headers"])
            assert r_open.status_code == 200 and r_open.json()["status"] == "ACTIVE", r_open.text
            assert client.post(f"/api/v1/flash-sales/{act_uid}/purchase/pg", headers=b1["headers"]).status_code == 404

            # ---- Proof of ZERO Auth HTTP RPC: STOP auth-api completely during flash admission! ----
            _run([*WSL, "docker", "stop", "booktrade-bt3-auth-api-1"])
            try:
                # Self-purchase rejected (409)
                r_self = client.post(
                    f"/api/v1/flash-sales/{act_uid}/purchase",
                    headers={**seller["headers"], "Idempotency-Key": "self-1", "X-Flash-Generation": "1"},
                    json={},
                )
                assert r_self.status_code == 409 and r_self.json()["failure_code"] == "self_purchase", r_self.text

                # Stale generation rejected (503 UNKNOWN)
                r_stale = client.post(
                    f"/api/v1/flash-sales/{act_uid}/purchase",
                    headers={**b1["headers"], "Idempotency-Key": "stale-1", "X-Flash-Generation": "9"},
                    json={},
                )
                assert r_stale.status_code == 503 and r_stale.json()["status"] == "UNKNOWN", r_stale.text

                # 12 concurrent same-key admissions for b1 -> all 202 QUEUED, single request_id, single debit!
                async def race_b1():
                    async with httpx.AsyncClient(base_url=GATEWAY_URL, timeout=10.0) as ac:
                        return await asyncio.gather(
                            *[
                                ac.post(
                                    f"/api/v1/flash-sales/{act_uid}/purchase",
                                    headers={**b1["headers"], "Idempotency-Key": "b1-op", "X-Flash-Generation": "1"},
                                    json={"expected_price_cents": 1200},
                                )
                                for _ in range(12)
                            ]
                        )

                b1_resps = asyncio.run(race_b1())
                assert {r.status_code for r in b1_resps} == {202}, [r.text for r in b1_resps]
                assert {r.json()["status"] for r in b1_resps} == {"QUEUED"}
                req_ids = {r.json()["request_id"] for r in b1_resps}
                assert len(req_ids) == 1
                b1_req_id = next(iter(req_ids))
                b1_req_uid = b1_req_id.split(".")[1]

                # Same key + different body -> 409 IdempotencyConflict
                r_conflict = client.post(
                    f"/api/v1/flash-sales/{act_uid}/purchase",
                    headers={**b1["headers"], "Idempotency-Key": "b1-op", "X-Flash-Generation": "1"},
                    json={"expected_price_cents": 9999},
                )
                assert r_conflict.status_code == 409, r_conflict.text

                # Alternate key by same buyer b1 -> 409 FAILED (buyer_limit)
                r_lim = client.post(
                    f"/api/v1/flash-sales/{act_uid}/purchase",
                    headers={**b1["headers"], "Idempotency-Key": "b1-alt", "X-Flash-Generation": "1"},
                    json={},
                )
                assert r_lim.status_code == 409 and r_lim.json()["failure_code"] == "buyer_limit", r_lim.text

                # b2 submits with wrong expected_price_cents (1) so StreamConsumer will reject locally & refund Redis!
                r_b2 = client.post(
                    f"/api/v1/flash-sales/{act_uid}/purchase",
                    headers={**b2["headers"], "Idempotency-Key": "b2-badprice", "X-Flash-Generation": "1"},
                    json={"expected_price_cents": 1},
                )
                assert r_b2.status_code == 202 and r_b2.json()["status"] == "QUEUED", r_b2.text
                b2_req_id = r_b2.json()["request_id"]

                # b3 takes the 3rd slot (Redis stock 1 -> 0) -> b4 gets 409 sold_out!
                r_b3 = client.post(
                    f"/api/v1/flash-sales/{act_uid}/purchase",
                    headers={**b3["headers"], "Idempotency-Key": "b3-op", "X-Flash-Generation": "1"},
                    json={},
                )
                assert r_b3.status_code == 202 and r_b3.json()["status"] == "QUEUED"
                r_b4 = client.post(
                    f"/api/v1/flash-sales/{act_uid}/purchase",
                    headers={**b4["headers"], "Idempotency-Key": "b4-soldout", "X-Flash-Generation": "1"},
                    json={},
                )
                assert r_b4.status_code == 409 and r_b4.json()["failure_code"] == "sold_out"

                # Result lookup authorization while auth-api is STILL STOPPED:
                assert client.get(f"/api/v1/flash-sales/requests/{b1_req_id}", headers=b1["headers"]).json()["status"] == "QUEUED"
                assert client.get(f"/api/v1/flash-sales/requests/{b1_req_id}", headers=admin["headers"]).json()["status"] == "QUEUED"
                assert client.get(f"/api/v1/flash-sales/requests/{b1_req_id}", headers=b2["headers"]).json()["status"] == "UNKNOWN"
            finally:
                _run([*WSL, "docker", "start", "booktrade-bt3-auth-api-1"])
                _wait_healthy("booktrade-bt3-auth-api-1")

            # ---- StreamConsumer Crash Recovery (before commit & after commit before XACK) + PREPARING repair ----
            # Execute deterministically inside inventory-api against real PG + real Redis!
            crash_py = f"""
import asyncio, json
from uuid import UUID
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from services.inventory.config import get_settings
from services.inventory.flash import runtime
from services.inventory.flash.admission import submit
from services.inventory.flash.consumer import StreamConsumer
from services.inventory.flash.results import lookup
from services.inventory.flash.runtime import GROUP, SaleKeys, redis_client
from services.inventory.models import (
    InventoryFlashActivity,
    InventoryFlashRequest,
    InventoryOutboxEvent,
    InventoryReservation,
)
from services.inventory.schemas import FlashPurchase
from bt_common.auth_verify import AuthenticatedActor

async def main():
    s = get_settings()
    engine = create_async_engine(s.DATABASE_URL, pool_size=3, max_overflow=0)
    sessions = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    act_uid = UUID("{act_uid}")
    b1_req_uid = UUID("{b1_req_uid}")
    b4_uid = UUID("{b4['uid']}")
    keys = SaleKeys(act_uid, 1)

    async with redis_client() as redis:
        assert await redis.xlen(keys.stream) == 3
        assert await redis.hget(keys.ledger, "stock") == "0"

        # 1) Crash BEFORE PG commit on first message (b1): full PG rollback, XPENDING=1!
        worker = StreamConsumer(redis, sessions, keys, "m4t1-crasher", min_idle_ms=0)
        orig_reserve = worker.service.reserve_flash_request

        async def fail_before_commit(*args, **kwargs):
            await orig_reserve(*args, **kwargs)
            raise RuntimeError("injected_crash_before_commit")

        worker.service.reserve_flash_request = fail_before_commit
        try:
            await worker.poll(count=1)
            raise AssertionError("Expected injected crash before commit")
        except RuntimeError as e:
            assert "before_commit" in str(e)

        async with sessions() as session:
            assert await session.get(InventoryFlashRequest, b1_req_uid) is None
            res_cnt = (await session.execute(select(func.count()).select_from(InventoryReservation).where(InventoryReservation.activity_uid == act_uid))).scalar_one()
            assert res_cnt == 0
        assert (await redis.xpending(keys.stream, GROUP))["pending"] == 1

        # 2) Crash AFTER PG commit, BEFORE XACK (mark_processing fails):
        #    PG durably holds FlashRequest(PROCESSING) + InventoryReservation(RESERVED) + flash.stock_reserved.v1 Outbox,
        #    while XPENDING stays 1!
        recovery = StreamConsumer(redis, sessions, keys, "m4t1-recovery", min_idle_ms=0)
        orig_mark = SaleKeys.mark_processing

        async def fail_before_xack(self, *args, **kwargs):
            raise RedisConnectionError("injected_crash_before_xack")

        SaleKeys.mark_processing = fail_before_xack
        try:
            await recovery.poll(count=1)
            raise AssertionError("Expected injected crash before XACK")
        except RedisConnectionError:
            pass
        finally:
            SaleKeys.mark_processing = orig_mark

        async with sessions() as session:
            fr = await session.get(InventoryFlashRequest, b1_req_uid)
            assert fr is not None and fr.status == "PROCESSING" and fr.order_uid is None
            res_cnt = (await session.execute(select(func.count()).select_from(InventoryReservation).where(InventoryReservation.activity_uid == act_uid))).scalar_one()
            out_cnt = (await session.execute(select(func.count()).select_from(InventoryOutboxEvent).where(InventoryOutboxEvent.event_type == "flash.stock_reserved.v1"))).scalar_one()
            act = await session.get(InventoryFlashActivity, act_uid)
            assert res_cnt == 1 and out_cnt == 1 and act.available == 2 and act.reserved == 1
        assert (await redis.xpending(keys.stream, GROUP))["pending"] == 1

        # 3) Reclaim & process remaining messages (b1 idempotent reclaim, b2 local price_changed FAILED -> Redis stock+1, b3 PROCESSING)!
        processed = 0
        while batch := await recovery.poll(count=16):
            processed += batch
        assert processed == 3, processed
        assert (await redis.xpending(keys.stream, GROUP))["pending"] == 0

        # Duplicate stream message for b1 must be strictly idempotent (still 2 reservations, 2 outbox events)!
        first_msg_id, first_fields = (await redis.xrange(keys.stream))[0]
        await redis.xadd(keys.stream, first_fields)
        assert await recovery.poll(count=16) == 1
        assert (await redis.xpending(keys.stream, GROUP))["pending"] == 0

        async with sessions() as session:
            res_cnt = (await session.execute(select(func.count()).select_from(InventoryReservation).where(InventoryReservation.activity_uid == act_uid))).scalar_one()
            out_cnt = (await session.execute(select(func.count()).select_from(InventoryOutboxEvent).where(InventoryOutboxEvent.event_type == "flash.stock_reserved.v1"))).scalar_one()
            act = await session.get(InventoryFlashActivity, act_uid)
            assert res_cnt == 2 and out_cnt == 2 and act.available == 1 and act.reserved == 2

        # Because b2 failed locally (price_changed), Redis stock was refunded to 1 and b2 buyer slot cleared!
        assert await redis.hget(keys.ledger, "stock") == "1"

        # 4) Explicit PREPARING (503) state & repair.lua recovery on b4!
        b4_actor = AuthenticatedActor(
            uid=b4_uid, role="user", is_verified=True, cred_ver=1,
            sid=act_uid, jti=act_uid, token_use="access", iat=0, exp=0, session_exp=0,
        )
        orig_admit = runtime.ADMIT
        try:
            runtime.ADMIT = orig_admit.replace("'XADD', stream, '*'", "'XADD', stream, 'invalid-id'")
            prep = await submit(sessions, redis, act_uid, b4_actor, "b4-prep", FlashPurchase(), 1)
            assert prep.status == "PREPARING", prep
            # Same-key replay while PREPARING must stay PREPARING (503)!
            prep_replay = await submit(sessions, redis, act_uid, b4_actor, "b4-prep", FlashPurchase(), 1)
            assert prep_replay.status == "PREPARING", prep_replay
            assert await redis.hget(keys.ledger, "stock") == "0"
            async with sessions() as session:
                lk = await lookup(session, redis, act_uid, UUID(prep.request_id.split(".")[1]), b4_actor)
                assert lk.status == "PREPARING", lk
        finally:
            runtime.ADMIT = orig_admit

        # repair.lua promotes PREPARING -> QUEUED -> StreamConsumer persists PROCESSING + Reservation + Outbox!
        repaired = await recovery.repair_prepared()
        assert repaired == 1, repaired
        assert await recovery.poll(count=16) == 1
        assert (await redis.xpending(keys.stream, GROUP))["pending"] == 0

        async with sessions() as session:
            act = await session.get(InventoryFlashActivity, act_uid)
            res_cnt = (await session.execute(select(func.count()).select_from(InventoryReservation).where(InventoryReservation.activity_uid == act_uid, InventoryReservation.status == "RESERVED"))).scalar_one()
            assert act.available == 0 and act.reserved == 3 and res_cnt == 3

        print(json.dumps({{"ok": True, "reserved": 3, "repaired": repaired, "b4_req_id": prep.request_id}}))
    await engine.dispose()

asyncio.run(main())
"""
            res = _exec_in_inventory("booktrade-bt3-inventory-api-1", crash_py)
            assert res["ok"] is True and res["reserved"] == 3 and res["repaired"] == 1
            b4_req_id = res["b4_req_id"]

            # ---- Verify HTTP status code separation over live gateway: PROCESSING returns 202 (NEVER 503)! ----
            r_proc_replay = client.post(
                f"/api/v1/flash-sales/{act_uid}/purchase",
                headers={**b1["headers"], "Idempotency-Key": "b1-op", "X-Flash-Generation": "1"},
                json={"expected_price_cents": 1200},
            )
            assert r_proc_replay.status_code == 202 and r_proc_replay.json()["status"] == "PROCESSING", r_proc_replay.text
            assert r_proc_replay.json()["order_uid"] is None

            r_proc_lookup = client.get(f"/api/v1/flash-sales/requests/{b1_req_id}", headers=b1["headers"])
            assert r_proc_lookup.status_code == 200 and r_proc_lookup.json()["status"] == "PROCESSING"

            r_b4_lookup = client.get(f"/api/v1/flash-sales/requests/{b4_req_id}", headers=b4["headers"])
            assert r_b4_lookup.status_code == 200 and r_b4_lookup.json()["status"] == "PROCESSING"

            # b2 local price_changed failure replays as 409 FAILED!
            r_b2_replay = client.post(
                f"/api/v1/flash-sales/{act_uid}/purchase",
                headers={**b2["headers"], "Idempotency-Key": "b2-badprice", "X-Flash-Generation": "1"},
                json={"expected_price_cents": 1},
            )
            assert r_b2_replay.status_code == 409 and r_b2_replay.json()["failure_code"] == "price_changed"
            assert client.get(f"/api/v1/flash-sales/requests/{b2_req_id}", headers=b2["headers"]).json()["failure_code"] == "price_changed"

            # Verify local inventory_db conservation equations are ALL 0!
            rec_resp = client.get(f"/api/v1/flash-sales/{act_uid}/reconciliation", headers=seller["headers"])
            assert rec_resp.status_code == 200, rec_resp.text
            rec_data = rec_resp.json()
            for key in ("quota_difference", "reserved_difference", "sold_difference", "listing_difference"):
                assert rec_data[key] == 0, rec_data
    finally:
        if redis_cleanup_keys:
            _run(
                [*WSL, "docker", "exec", "booktrade-bt3-redis-critical-1", "redis-cli", "DEL", *redis_cleanup_keys],
                check=False,
            )
        _cleanup(users=users, books=books, activities=activities)
        # Restore default fail-closed inventory-api (BT3_FLASH_SALE_TEST_MODE=false) and restart inventory-worker!
        _compose("up", "-d", "--no-deps", "inventory-api")
        _run([*WSL, "docker", "start", "booktrade-bt3-inventory-worker-1"], check=False)
        _wait_healthy("booktrade-bt3-inventory-api-1")
        _wait_healthy("booktrade-bt3-inventory-worker-1")
