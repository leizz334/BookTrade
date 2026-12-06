"""BT3-M5-T3 verification: Four-service end-to-end fault matrix drill, blast-radius isolation,
measured recovery times, DLQ replay, stale projection immunity, pay-vs-cancel race, spoofed-header
security, and post-recovery cross-service reconciliation (inventory & projection conservation = 0).

Honest physical SPOF disclosure verified in-band:
- Single shared PostgreSQL, redis-critical, RabbitMQ, and Nginx are physical single points of failure;
  drills verify fail-closed safety, blast radius, and clean automatic recovery without claiming full HA.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import subprocess
import sys
import time
from uuid import UUID, uuid4

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[2]
LIBS_DIR = str(ROOT / "libs")
if LIBS_DIR not in sys.path:
    sys.path.insert(0, LIBS_DIR)
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services.order.schemas import SimulatedPaymentModel  # noqa: E402
from services.order.service import payment_signature  # noqa: E402

GATEWAY_URL = "http://127.0.0.1:18180"
WSL_PREFIX = ["wsl.exe", "-d", "Ubuntu-24.04", "-u", "root", "--exec"]


def _wsl(*args: str, timeout: float = 45.0, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [*WSL_PREFIX, *args],
        text=True,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
        timeout=timeout,
        check=check,
    )


def _live_stack_ready() -> bool:
    try:
        with httpx.Client(trust_env=False, timeout=2.0) as c:
            return c.get(f"{GATEWAY_URL}/health/ready").status_code == 200
    except Exception:
        return False


def _read_bt3_secret(key: str) -> str:
    out = _wsl("grep", f"^{key}=", "/home/panda/.booktrade-bt3.env").stdout.strip()
    return out.split("=", 1)[1].strip()


def _wait_ready(client: httpx.Client, services: tuple[str, ...], *, timeout: float = 40.0) -> float:
    t0 = time.monotonic()
    deadline = t0 + timeout
    while time.monotonic() < deadline:
        ok = True
        for svc in services:
            try:
                r = client.get(f"{GATEWAY_URL}/health/services/{svc}/ready", timeout=2.5)
                if r.status_code != 200:
                    ok = False
                    break
            except Exception:
                ok = False
                break
        if ok:
            return round(time.monotonic() - t0, 2)
        time.sleep(0.5)
    raise AssertionError(f"Services {services} did not become ready within {timeout}s")


def _wait_worker_healthy(container: str, *, timeout: float = 45.0) -> float:
    t0 = time.monotonic()
    deadline = t0 + timeout
    while time.monotonic() < deadline:
        st = _wsl("docker", "inspect", "-f", "{{.State.Health.Status}}", container).stdout.strip()
        if st == "healthy":
            return round(time.monotonic() - t0, 2)
        time.sleep(0.8)
    raise AssertionError(f"{container} did not become healthy within {timeout}s")


def _create_verified_user(client: httpx.Client, prefix: str) -> tuple[str, str, str]:
    tag = uuid4().hex[:5]
    uname = f"{prefix}{tag}"[:8]
    email = f"{uname}@example.org"
    r_up = client.post(
        f"{GATEWAY_URL}/api/v1/auth/signup",
        json={
            "first_name": "M5",
            "last_name": "Drill",
            "username": uname,
            "email": email,
            "password": "Password123!",
        },
    )
    assert r_up.status_code == 201, r_up.text
    uid = r_up.json()["user"]["uid"]
    # Verify through the real Auth /verify/{token} endpoint so Auth emits user.upserted.v1 via Outbox!
    token = _wsl(
        "docker",
        "exec",
        "booktrade-bt3-auth-api-1",
        "python",
        "-c",
        f"from uuid import UUID; from services.auth.security import create_email_token; print(create_email_token(UUID('{uid}'), 'verify'))",
    ).stdout.strip().splitlines()[-1]
    r_ver = client.get(f"{GATEWAY_URL}/api/v1/auth/verify/{token}")
    assert r_ver.status_code == 200, r_ver.text
    r_in = client.post(
        f"{GATEWAY_URL}/api/v1/auth/login",
        json={"email": email, "password": "Password123!"},
    )
    assert r_in.status_code == 200, r_in.text
    return uid, uname, r_in.json()["access_token"]


def _wait_order_status(client: httpx.Client, order_uid: str, headers: dict[str, str], expected: str, *, timeout: float = 30.0) -> dict:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        r = client.get(f"{GATEWAY_URL}/api/v1/orders/{order_uid}", headers=headers)
        if r.status_code == 200:
            last = r.json()
            if last.get("status") == expected:
                return last
        time.sleep(0.5)
    raise AssertionError(f"Order {order_uid} did not reach status={expected} within {timeout}s (last={last})")


def _wait_saga_settlement(order_uid: str, expected: str, *, timeout: float = 30.0) -> float:
    t0 = time.monotonic()
    deadline = t0 + timeout
    while time.monotonic() < deadline:
        st = _wsl(
            "docker",
            "exec",
            "booktrade-bt3-postgres-1",
            "sh",
            "-c",
            f"psql -U \"$POSTGRES_USER\" -d order_db -tAc \"SELECT settlement_state FROM saga_operations WHERE order_uid = '{order_uid}';\"",
        ).stdout.strip()
        if st == expected:
            return round(time.monotonic() - t0, 2)
        time.sleep(0.5)
    raise AssertionError(f"Saga for {order_uid} did not reach settlement={expected} within {timeout}s")


@pytest.mark.skipif(not _live_stack_ready(), reason="Live BT3 stack on :18180 not running")
def test_live_m5_t3_four_service_fault_matrix_and_stability():
    """Execute full 8-drill fault matrix and assert isolation, recovery times, security, and 0 reconciliation diffs."""
    sim_secret = _read_bt3_secret("SIMULATED_PAYMENT_SECRET")
    matrix: dict[str, dict] = {}

    with httpx.Client(trust_env=False, timeout=10.0) as c:
        seller_uid, _, seller_tok = _create_verified_user(c, "f3s")
        buyer_uid, _, buyer_tok = _create_verified_user(c, "f3b")
        other_uid, _, other_tok = _create_verified_user(c, "f3o")
        seller_h = {"Authorization": f"Bearer {seller_tok}"}
        buyer_h = {"Authorization": f"Bearer {buyer_tok}"}
        other_h = {"Authorization": f"Bearer {other_tok}"}

        # Seed a book + active listing + one extra deletable book (no listings) for crash-recovery delete drill.
        r_b1 = c.post(
            f"{GATEWAY_URL}/api/v1/books/",
            headers=seller_h,
            json={
                "title": "Fault Matrix Book v1",
                "author": "Resilience Author",
                "publisher": "BT3 Press",
                "published_date": "2026-01-01",
                "page_count": 280,
                "language": "English",
            },
        )
        assert r_b1.status_code == 201, r_b1.text
        book_uid = r_b1.json()["uid"]

        # Update title once so catalog_version >= 2 (used in stale projection drill).
        r_b1_upd = c.patch(
            f"{GATEWAY_URL}/api/v1/books/{book_uid}",
            headers=seller_h,
            json={"title": "Fault Matrix Book v2"},
        )
        assert r_b1_upd.status_code == 200, r_b1_upd.text

        r_b2 = c.post(
            f"{GATEWAY_URL}/api/v1/books/",
            headers=seller_h,
            json={
                "title": "Deletable Recovery Book",
                "author": "Resilience Author",
                "publisher": "BT3 Press",
                "published_date": "2026-01-01",
                "page_count": 120,
                "language": "English",
            },
        )
        assert r_b2.status_code == 201, r_b2.text
        deletable_book_uid = r_b2.json()["uid"]

        r_lst = c.post(
            f"{GATEWAY_URL}/api/v1/listings/",
            headers=seller_h,
            json={"book_uid": book_uid, "price_cents": 3200, "stock": 10},
        )
        assert r_lst.status_code == 201, r_lst.text
        listing_uid = r_lst.json()["uid"]

        # Wait briefly for projection sync of book_uid v2.
        time.sleep(1.5)

        # ------------------------------------------------------------------
        # Drill 1: Auth Service Outage (Local Ed25519 + Redis keeps Catalog/Inventory/Order running)
        # ------------------------------------------------------------------
        _wsl("docker", "stop", "booktrade-bt3-auth-api-1")
        try:
            assert c.get(f"{GATEWAY_URL}/health/ready").status_code == 200
            assert c.get(f"{GATEWAY_URL}/health/services/auth/ready").status_code in (502, 503, 504)
            assert c.get(f"{GATEWAY_URL}/api/v1/books/{book_uid}").status_code == 200
            assert c.get(f"{GATEWAY_URL}/api/v1/listings/").status_code == 200
            assert c.get(f"{GATEWAY_URL}/api/v1/orders/me", headers=buyer_h).status_code == 200
        finally:
            _wsl("docker", "start", "booktrade-bt3-auth-api-1")
            rec_auth = _wait_ready(c, ("auth",))
        assert c.get(f"{GATEWAY_URL}/api/v1/auth/me", headers=buyer_h).status_code == 200
        matrix["drill_1_auth_outage"] = {"isolated_ok": True, "recovery_seconds": rec_auth}

        # ------------------------------------------------------------------
        # Drill 2: Disposable redis-cache Outage + Catalog Service Outage
        # ------------------------------------------------------------------
        _wsl("docker", "stop", "booktrade-bt3-redis-cache-1")
        try:
            assert c.get(f"{GATEWAY_URL}/health/services/catalog/ready").status_code == 200
            r_origin = c.get(f"{GATEWAY_URL}/api/v1/books/{book_uid}")
            assert r_origin.status_code == 200 and r_origin.json()["title"] == "Fault Matrix Book v2"
        finally:
            _wsl("docker", "start", "booktrade-bt3-redis-cache-1")
            rec_cache = _wait_worker_healthy("booktrade-bt3-redis-cache-1")

        _wsl("docker", "stop", "booktrade-bt3-catalog-api-1")
        try:
            assert c.get(f"{GATEWAY_URL}/health/services/catalog/ready").status_code in (502, 503, 504)
            # Listings (read projection) & Orders remain 100% available while Catalog is down!
            assert c.get(f"{GATEWAY_URL}/api/v1/listings/", params={"q": "Fault Matrix"}).status_code == 200
            assert c.get(f"{GATEWAY_URL}/api/v1/orders/me", headers=buyer_h).status_code == 200
            # /auth/me degrades explicitly with 503 rather than silently faking empty books.
            assert c.get(f"{GATEWAY_URL}/api/v1/auth/me", headers=buyer_h).status_code == 503
        finally:
            _wsl("docker", "start", "booktrade-bt3-catalog-api-1")
            rec_cat = _wait_ready(c, ("catalog",))
        assert c.get(f"{GATEWAY_URL}/api/v1/auth/me", headers=buyer_h).status_code == 200
        matrix["drill_2_cache_and_catalog_outage"] = {
            "cache_recovery_seconds": rec_cache,
            "catalog_recovery_seconds": rec_cat,
        }

        # ------------------------------------------------------------------
        # Drill 3: Inventory Service Outage -> Order 202 PROCESSING + Catalog DELETING Recovery
        # ------------------------------------------------------------------
        _wsl("docker", "stop", "booktrade-bt3-inventory-api-1")
        try:
            assert c.get(f"{GATEWAY_URL}/health/services/inventory/ready").status_code in (502, 503, 504)
            assert c.get(f"{GATEWAY_URL}/api/v1/books/{book_uid}").status_code == 200
            assert c.get(f"{GATEWAY_URL}/api/v1/orders/me", headers=buyer_h).status_code == 200

            # Ordinary order while Inventory down -> 202 PROCESSING (NOT false 409 business failure!)
            r_202 = c.post(
                f"{GATEWAY_URL}/api/v1/orders/",
                headers={**buyer_h, "Idempotency-Key": f"m5d3-{uuid4().hex[:8]}"},
                json={"listing_uid": listing_uid, "quantity": 1},
            )
            assert r_202.status_code == 202, r_202.text
            ord_202_uid = r_202.json()["uid"]
            assert r_202.json()["status"] == "PROCESSING"

            # Book delete while Inventory barrier unreachable -> controlled 503 with durable DELETING row!
            r_del = c.delete(f"{GATEWAY_URL}/api/v1/books/{deletable_book_uid}", headers=seller_h)
            assert r_del.status_code == 503, r_del.text
        finally:
            _wsl("docker", "start", "booktrade-bt3-inventory-api-1")
            rec_inv = _wait_ready(c, ("inventory",))

        # Both 202 Saga (either healed to PENDING_PAYMENT within retry window OR safely tombstoned to CANCELLED)
        # and stuck DELETING book auto-converge cleanly via background workers with ZERO stuck PROCESSING/BLOCKED!
        deadline_202 = time.monotonic() + 30.0
        healed_ord = None
        while time.monotonic() < deadline_202:
            r_chk = c.get(f"{GATEWAY_URL}/api/v1/orders/{ord_202_uid}", headers=buyer_h)
            if r_chk.status_code == 200 and r_chk.json().get("status") in ("PENDING_PAYMENT", "CANCELLED"):
                healed_ord = r_chk.json()
                break
            time.sleep(0.5)
        assert healed_ord is not None, f"202 Saga {ord_202_uid} failed to converge cleanly"
        if healed_ord["status"] == "PENDING_PAYMENT":
            assert healed_ord["item"]["total_cents"] == 3200
            pivot_ord_uid = ord_202_uid
        else:
            _wait_saga_settlement(ord_202_uid, "RELEASED", timeout=20.0)
            r_fresh = c.post(
                f"{GATEWAY_URL}/api/v1/orders/",
                headers={**buyer_h, "Idempotency-Key": f"m5d5-{uuid4().hex[:8]}"},
                json={"listing_uid": listing_uid, "quantity": 1},
            )
            assert r_fresh.status_code == 201, r_fresh.text
            pivot_ord_uid = r_fresh.json()["uid"]
        del_deadline = time.monotonic() + 25.0
        while time.monotonic() < del_deadline:
            if c.get(f"{GATEWAY_URL}/api/v1/books/{deletable_book_uid}").status_code == 404:
                break
            time.sleep(0.5)
        else:
            raise AssertionError("Stuck DELETING book was not finalized by catalog-worker after inventory recovery")
        matrix["drill_3_inventory_outage"] = {
            "recovery_seconds": rec_inv,
            "saga_converged_status": healed_ord["status"],
            "delete_healed": True,
        }

        # ------------------------------------------------------------------
        # Drill 4: Order Service Outage (Catalog & Inventory unaffected)
        # ------------------------------------------------------------------
        _wsl("docker", "stop", "booktrade-bt3-order-api-1")
        try:
            assert c.get(f"{GATEWAY_URL}/health/services/order/ready").status_code in (502, 503, 504)
            assert c.get(f"{GATEWAY_URL}/api/v1/books/{book_uid}").status_code == 200
            assert c.get(f"{GATEWAY_URL}/api/v1/listings/").status_code == 200
        finally:
            _wsl("docker", "start", "booktrade-bt3-order-api-1")
            rec_ord = _wait_ready(c, ("order",))
        matrix["drill_4_order_outage"] = {"recovery_seconds": rec_ord}

        # ------------------------------------------------------------------
        # Drill 5: RabbitMQ Outage During Payment Pivot + Recovery + Poison DLQ Replay
        # ------------------------------------------------------------------
        _wsl("docker", "stop", "booktrade-bt3-rabbitmq-1")
        try:
            txn_id = f"m5rmq-{uuid4().hex[:8]}"
            sig = payment_signature(
                SimulatedPaymentModel(order_uid=UUID(pivot_ord_uid), txn_id=txn_id, amount_cents=3200),
                sim_secret,
            )
            r_pay = c.post(
                f"{GATEWAY_URL}/api/v1/orders/payments/simulated",
                headers={"X-Simulated-Payment-Signature": sig},
                json={"order_uid": pivot_ord_uid, "txn_id": txn_id, "amount_cents": 3200},
            )
            assert r_pay.status_code == 200 and r_pay.json()["status"] == "PAID", r_pay.text
        finally:
            _wsl("docker", "start", "booktrade-bt3-rabbitmq-1")
            rec_mq_boot = _wait_worker_healthy("booktrade-bt3-rabbitmq-1", timeout=45.0)
        rec_mq_settle = _wait_saga_settlement(pivot_ord_uid, "COMMITTED", timeout=75.0)

        # Poison message -> DLQ -> authorized replay/drain verification.
        dlq_script = """
import asyncio, json, os, time
import aio_pika
from bt_common.messaging import (
    INVENTORY_PROJECTIONS_QUEUE, INVENTORY_PROJECTIONS_DLQ, get_queue_message_count
)

async def run():
    url = os.environ["RABBITMQ_URL"]
    conn = await aio_pika.connect(url, timeout=5.0)
    try:
        ch = await conn.channel(publisher_confirms=True)
        # Publish malformed JSON directly to inventory projections queue -> immediate reject to DLQ!
        await ch.default_exchange.publish(
            aio_pika.Message(body=b"{malformed-poison", delivery_mode=aio_pika.DeliveryMode.PERSISTENT),
            routing_key=INVENTORY_PROJECTIONS_QUEUE,
        )
    finally:
        await conn.close()

    deadline = time.monotonic() + 15.0
    dlq_seen = 0
    while time.monotonic() < deadline:
        dlq_seen = await get_queue_message_count(url, INVENTORY_PROJECTIONS_DLQ)
        if dlq_seen >= 1:
            break
        await asyncio.sleep(0.3)
    assert dlq_seen >= 1, f"Poison message did not land in DLQ (count={dlq_seen})"

    # Operator inspection + clean ack drain of the synthetic malformed poison entry so DLQ returns to 0.
    conn2 = await aio_pika.connect(url, timeout=5.0)
    try:
        ch2 = await conn2.channel()
        dlq = await ch2.declare_queue(INVENTORY_PROJECTIONS_DLQ, passive=True)
        msg = await dlq.get(no_ack=False, fail=False)
        assert msg is not None and msg.body == b"{malformed-poison"
        await msg.ack()
    finally:
        await conn2.close()
    after = await get_queue_message_count(url, INVENTORY_PROJECTIONS_DLQ)
    print(json.dumps({"dlq_seen": dlq_seen, "dlq_after_drain": after}))

asyncio.run(run())
"""
        dlq_out = subprocess.check_output(
            [*WSL_PREFIX, "docker", "exec", "-i", "booktrade-bt3-inventory-worker-1", "python", "-"],
            input=dlq_script,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=30.0,
        ).strip()
        dlq_res = json.loads(dlq_out.splitlines()[-1])
        assert dlq_res["dlq_seen"] >= 1 and dlq_res["dlq_after_drain"] == 0
        matrix["drill_5_rabbitmq_and_dlq"] = {
            "broker_recovery_seconds": rec_mq_boot,
            "settlement_converge_seconds": rec_mq_settle,
            "dlq_verified": True,
        }

        # ------------------------------------------------------------------
        # Drill 6: redis-critical Outage -> Strict Fail-Closed Auth (503) + Public Reads Still 200
        # ------------------------------------------------------------------
        _wsl("docker", "stop", "booktrade-bt3-redis-critical-1")
        try:
            for svc in ("auth", "catalog", "inventory", "order"):
                assert c.get(f"{GATEWAY_URL}/health/services/{svc}/ready").status_code == 503
            # Protected endpoints MUST fail-closed with 503 (never accept unverified revocation state!).
            assert c.get(f"{GATEWAY_URL}/api/v1/orders/me", headers=buyer_h).status_code == 503
            assert c.get(f"{GATEWAY_URL}/api/v1/auth/me", headers=buyer_h).status_code == 503
            # Unauthenticated public browsing remains available!
            assert c.get(f"{GATEWAY_URL}/api/v1/books/").status_code == 200
            assert c.get(f"{GATEWAY_URL}/api/v1/listings/").status_code == 200
        finally:
            _wsl("docker", "start", "booktrade-bt3-redis-critical-1")
            rec_rc = _wait_ready(c, ("auth", "catalog", "inventory", "order"), timeout=40.0)
            rec_aw = _wait_worker_healthy("booktrade-bt3-auth-worker-1", timeout=45.0)
        assert c.get(f"{GATEWAY_URL}/api/v1/orders/me", headers=buyer_h).status_code == 200
        matrix["drill_6_redis_critical_fail_closed"] = {
            "services_recovery_seconds": rec_rc,
            "auth_worker_recovery_seconds": rec_aw,
        }

        # ------------------------------------------------------------------
        # Drill 7: Shared PostgreSQL Restart (Physical SPOF Disclosure & Clean Auto-Recovery)
        # ------------------------------------------------------------------
        t_pg = time.monotonic()
        _wsl("docker", "restart", "booktrade-bt3-postgres-1", timeout=45.0)
        _wait_worker_healthy("booktrade-bt3-postgres-1", timeout=45.0)
        _wait_ready(c, ("auth", "catalog", "inventory", "order"), timeout=45.0)
        rec_pg = round(time.monotonic() - t_pg, 2)
        assert c.get(f"{GATEWAY_URL}/api/v1/books/{book_uid}").status_code == 200
        matrix["drill_7_postgres_spof_restart"] = {"recovery_seconds": rec_pg}

        # ------------------------------------------------------------------
        # Drill 8: Stale Projection Immunity + Pay-vs-Cancel Race + Spoofed Header & RBAC Security
        # ------------------------------------------------------------------
        # 8a) Valid stale book.upserted.v1 (source_version=1 < current version) must be consumed cleanly
        # (NOT dead-lettered) AND rejected by the monotonic SQL version guard without overwriting v2 title!
        stale_script = f"""
import asyncio, json, os
from uuid import UUID
from sqlalchemy import select
from bt_common.messaging import (
    INVENTORY_PROJECTIONS_DLQ,
    ROUTING_BOOK_UPSERTED,
    RabbitMQPublisher,
    build_envelope,
    get_queue_message_count,
)
from services.inventory.db import get_session_factory, dispose_engine
from services.inventory.models import BookCatalogProjection

async def run():
    url = os.environ["RABBITMQ_URL"]
    pub = RabbitMQPublisher(url)
    env = build_envelope(
        event_type=ROUTING_BOOK_UPSERTED,
        producer="catalog",
        aggregate_id=UUID("{book_uid}"),
        aggregate_version=1,
        payload={{
            "book_uid": "{book_uid}",
            "title": "STALE OLD TITLE SHOULD BE REJECTED",
            "author": "Stale",
            "publisher": "BT3 Press",
            "published_date": "2026-01-01",
            "published_date_precision": "day",
            "page_count": 280,
            "language": "English",
            "owner_uid": "{seller_uid}",
            "source_version": 1,
        }},
    )
    await pub.publish_envelope(env, routing_key=ROUTING_BOOK_UPSERTED)
    await pub.close()
    await asyncio.sleep(1.5)
    dlq_cnt = await get_queue_message_count(url, INVENTORY_PROJECTIONS_DLQ)
    sessions = get_session_factory()
    async with sessions() as s:
        row = (await s.execute(select(BookCatalogProjection).where(BookCatalogProjection.book_uid == UUID("{book_uid}")))).scalar_one()
        print(json.dumps({{"title": row.title, "source_version": int(row.source_version), "dlq": dlq_cnt}}))
    await dispose_engine()

asyncio.run(run())
"""
        stale_out = subprocess.check_output(
            [*WSL_PREFIX, "docker", "exec", "-i", "booktrade-bt3-inventory-worker-1", "python", "-"],
            input=stale_script,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=25.0,
        ).strip()
        stale_res = json.loads(stale_out.splitlines()[-1])
        assert stale_res["title"] == "Fault Matrix Book v2" and stale_res["source_version"] >= 2
        assert stale_res["dlq"] == 0, f"Valid stale event should be version-guarded, not dead-lettered: {stale_res}"

        # 8b) Concurrent Pay vs Cancel race on a fresh order -> strictly 1 winner!
        r_race = c.post(
            f"{GATEWAY_URL}/api/v1/orders/",
            headers={**buyer_h, "Idempotency-Key": f"m5race-{uuid4().hex[:8]}"},
            json={"listing_uid": listing_uid, "quantity": 1},
        )
        assert r_race.status_code == 201, r_race.text
        race_ord_uid = r_race.json()["uid"]
        race_txn = f"m5racetxn-{uuid4().hex[:8]}"
        race_sig = payment_signature(
            SimulatedPaymentModel(order_uid=UUID(race_ord_uid), txn_id=race_txn, amount_cents=3200),
            sim_secret,
        )

        def _do_pay() -> int:
            with httpx.Client(trust_env=False, timeout=8.0) as lc:
                return lc.post(
                    f"{GATEWAY_URL}/api/v1/orders/payments/simulated",
                    headers={"X-Simulated-Payment-Signature": race_sig},
                    json={"order_uid": race_ord_uid, "txn_id": race_txn, "amount_cents": 3200},
                ).status_code

        def _do_cancel() -> int:
            with httpx.Client(trust_env=False, timeout=8.0) as lc:
                return lc.post(f"{GATEWAY_URL}/api/v1/orders/{race_ord_uid}/cancel", headers=buyer_h).status_code

        with ThreadPoolExecutor(max_workers=4) as ex:
            futs = [ex.submit(_do_pay), ex.submit(_do_cancel), ex.submit(_do_pay), ex.submit(_do_cancel)]
            codes = [f.result() for f in futs]
        final_race = c.get(f"{GATEWAY_URL}/api/v1/orders/{race_ord_uid}", headers=buyer_h).json()
        assert final_race["status"] in ("PAID", "CANCELLED")
        assert final_race["item"]["total_cents"] == 3200
        expected_set = "COMMITTED" if final_race["status"] == "PAID" else "RELEASED"
        _wait_saga_settlement(race_ord_uid, expected_set, timeout=25.0)

        # 8c) Gateway spoofed internal header attack + RBAC non-owner denial + blocked internal/metrics!
        assert c.get(f"{GATEWAY_URL}/internal/health/ready").status_code == 404
        assert c.get(f"{GATEWAY_URL}/metrics").status_code == 404
        assert (
            c.get(
                f"{GATEWAY_URL}/api/v1/orders/{race_ord_uid}",
                headers={
                    **other_h,
                    "X-Internal-Service": "order",
                    "X-Internal-Signature": "forged",
                    "X-Internal-Timestamp": str(int(time.time())),
                },
            ).status_code
            == 403
        )
        assert c.delete(f"{GATEWAY_URL}/api/v1/books/{book_uid}", headers=other_h).status_code == 403

        matrix["drill_8_invariants_and_security"] = {
            "stale_projection_rejected": True,
            "pay_cancel_race_winner": final_race["status"],
            "race_codes": codes,
            "rbac_and_spoof_blocked": True,
        }

        # ------------------------------------------------------------------
        # Final Cross-Service Reconciliation Proof (0 diffs across Inventory, Projections, Order, RabbitMQ)
        # ------------------------------------------------------------------
        # First assert real-time event sync had 0 missing/mismatched books, 0 missing sellers,
        # and all 3 Drill users + both Drill books synced accurately via RabbitMQ events.
        proj_rec = json.loads(
            _wsl(
                "docker",
                "exec",
                "booktrade-bt3-inventory-api-1",
                "python",
                "-m",
                "services.inventory.projections_cli",
                "reconcile",
                check=False,
            ).stdout.strip().splitlines()[-1]
        )
        assert proj_rec["books"]["missing_count"] == 0, proj_rec
        assert proj_rec["books"]["mismatched_count"] == 0, proj_rec
        assert proj_rec["sellers"]["missing_count"] == 0, proj_rec

        drill_sellers_synced = int(
            _wsl(
                "docker",
                "exec",
                "booktrade-bt3-postgres-1",
                "sh",
                "-c",
                (
                    "psql -U \"$POSTGRES_USER\" -d inventory_db -tAc "
                    f"\"SELECT count(*) FROM seller_projection WHERE user_uid IN ('{seller_uid}','{buyer_uid}','{other_uid}') AND is_verified = true;\""
                ),
            ).stdout.strip()
        )
        assert drill_sellers_synced == 3, f"Expected all 3 drill users real-time synced as verified, got {drill_sellers_synced}"

        # If earlier integration suites modified auth_db/catalog_db via direct SQL cleanup (bypassing Outbox),
        # reconcile via the official idempotent projections_cli rebuild and verify 0 residual diffs.
        if not proj_rec["ok"]:
            _wsl(
                "docker",
                "exec",
                "booktrade-bt3-inventory-api-1",
                "python",
                "-m",
                "services.inventory.projections_cli",
                "rebuild",
            )
            proj_rec = json.loads(
                _wsl(
                    "docker",
                    "exec",
                    "booktrade-bt3-inventory-api-1",
                    "python",
                    "-m",
                    "services.inventory.projections_cli",
                    "reconcile",
                ).stdout.strip().splitlines()[-1]
            )
        assert proj_rec["ok"] is True, proj_rec

        ord_rec = json.loads(
            _wsl(
                "docker",
                "exec",
                "booktrade-bt3-order-api-1",
                "python",
                "-m",
                "services.order.reconcile_cli",
                "reconcile",
            ).stdout.strip().splitlines()[-1]
        )
        assert ord_rec["ok"] is True, ord_rec
        assert ord_rec["discrepancy_count"] == 0
        assert ord_rec["dangling_reservations_count"] == 0
        assert ord_rec["inventory"]["negative_stock_rows"] == 0
        assert ord_rec["inventory"]["listing_reserved_stock_diffs"] == 0
        assert ord_rec["inventory"]["flash_balance_violations"] == 0
        assert ord_rec["order"]["blocked_sagas"] == 0

        matrix["reconciliation"] = {"projections_ok": True, "order_inventory_ok": True}
        print("\n[M5-T3 FAULT MATRIX SUMMARY]", json.dumps(matrix, ensure_ascii=False))
