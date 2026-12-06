"""BT3-M3-T4 acceptance: 4-service gateway cutover, trade-* safe retirement, gateway readiness &
fault isolation semantics, full 4-service E2E business + concurrency flow, and cross-service
Saga reconciliation / settlement redrive / BLOCKED escalation / dangling reservation audit.
"""

from __future__ import annotations

import asyncio
import json
import subprocess
import time
from uuid import uuid4

import httpx
import pytest

WSL = ["wsl.exe", "-d", "Ubuntu-24.04", "-u", "root", "--exec"]
GATEWAY_URL = "http://127.0.0.1:18180"


def _run(cmd: list[str], *, check: bool = True, input_text: str | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        input=input_text,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
        check=check,
    )


def _four_services_live() -> bool:
    try:
        r_a = httpx.get(f"{GATEWAY_URL}/api/v1/auth/me", timeout=1.5)
        r_c = httpx.get(f"{GATEWAY_URL}/api/v1/books/", timeout=1.5)
        r_i = httpx.get(f"{GATEWAY_URL}/api/v1/listings/", timeout=1.5)
        r_o = httpx.get(f"{GATEWAY_URL}/api/v1/orders/me", timeout=1.5)
        return (
            r_a.headers.get("x-service-name") == "auth"
            and r_c.headers.get("x-service-name") == "catalog"
            and r_i.headers.get("x-service-name") == "inventory"
            and r_o.headers.get("x-service-name") == "order"
        )
    except Exception:
        return False


pytestmark = pytest.mark.skipif(
    not _four_services_live(),
    reason="booktrade-bt3 4-service gateway cutover (auth, catalog, inventory, order) is not active",
)


def _pg_exec(role: str, db: str, pw_var: str, sql: str, *, check: bool = True) -> subprocess.CompletedProcess[str]:
    script = (
        f". /home/panda/.booktrade-bt3.env && "
        f'docker exec -i -e PGPASSWORD="${pw_var}" booktrade-bt3-postgres-1 '
        f"psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -U {role} -d {db} -t -A"
    )
    return _run([*WSL, "sh", "-c", script], input_text=sql, check=check)


def _py_in(container: str, code: str) -> str:
    res = _run([*WSL, "docker", "exec", "-i", container, "python", "-"], input_text=code, check=False)
    if res.returncode != 0:
        raise AssertionError(
            f"python in {container} failed ({res.returncode}):\nSTDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}"
        )
    return res.stdout.strip()


def _create_verified_user(prefix: str) -> tuple[str, str, str]:
    tag = uuid4().hex[:5]
    uname = f"{prefix}{tag}"[:8]
    email = f"{uname}@example.org"
    r_up = httpx.post(
        f"{GATEWAY_URL}/api/v1/auth/signup",
        json={
            "first_name": "M3",
            "last_name": "T4",
            "username": uname,
            "email": email,
            "password": "Password123!",
        },
        timeout=5.0,
    )
    assert r_up.status_code == 201, r_up.text
    uid = r_up.json()["user"]["uid"]
    token_json = _py_in(
        "booktrade-bt3-auth-api-1",
        f'import json; from uuid import UUID; from services.auth.security import create_email_token; print(json.dumps({{"t": create_email_token(UUID("{uid}"), "verify")}}))',
    )
    verify_token = json.loads(token_json.splitlines()[-1])["t"]
    r_v = httpx.get(f"{GATEWAY_URL}/api/v1/auth/verify/{verify_token}", timeout=5.0)
    assert r_v.status_code == 200, r_v.text
    r_in = httpx.post(
        f"{GATEWAY_URL}/api/v1/auth/login",
        json={"email": email, "password": "Password123!"},
        timeout=5.0,
    )
    assert r_in.status_code == 200, r_in.text
    return uid, uname, r_in.json()["access_token"]


def _payment_sig(order_uid: str, txn_id: str, amount_cents: int) -> str:
    out = _py_in(
        "booktrade-bt3-order-api-1",
        f"""
import json, os
from uuid import UUID
from services.order.service import payment_signature
from services.order.schemas import SimulatedPaymentModel
sig = payment_signature(SimulatedPaymentModel(order_uid=UUID("{order_uid}"), txn_id="{txn_id}", amount_cents={amount_cents}), os.environ["SIMULATED_PAYMENT_SECRET"])
print(json.dumps({{"sig": sig}}))
""",
    )
    return json.loads(out.splitlines()[-1])["sig"]


def _wait_healthy(container: str, timeout: float = 25.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        st = _run([*WSL, "docker", "inspect", "-f", "{{.State.Health.Status}}", container], check=False).stdout.strip()
        if st == "healthy":
            return
        time.sleep(0.5)
    raise AssertionError(f"Container {container} did not become healthy within {timeout}s")


def test_four_service_gateway_cutover_trade_retired_and_readiness_semantics():
    """Verify retired trade-*/compat-* containers are absent, all 13 default 4-service containers
    are healthy, exact route ownership (including /flash-sales/orders/* -> order), M3-M4 flash gate,
    and gateway readiness / fault-isolation semantics.
    """
    ps_all = _run(
        [*WSL, "docker", "ps", "-a", "--filter", "name=booktrade-bt3-", "--format", "{{.Names}}\t{{.Status}}"]
    ).stdout
    assert "compat-api" not in ps_all
    assert "trade-api" not in ps_all
    assert "trade-worker" not in ps_all
    assert "trade-migrate" not in ps_all

    expected_running = {
        "booktrade-bt3-postgres-1",
        "booktrade-bt3-redis-critical-1",
        "booktrade-bt3-redis-cache-1",
        "booktrade-bt3-rabbitmq-1",
        "booktrade-bt3-gateway-1",
        "booktrade-bt3-auth-api-1",
        "booktrade-bt3-auth-worker-1",
        "booktrade-bt3-catalog-api-1",
        "booktrade-bt3-catalog-worker-1",
        "booktrade-bt3-inventory-api-1",
        "booktrade-bt3-inventory-worker-1",
        "booktrade-bt3-order-api-1",
        "booktrade-bt3-order-worker-1",
    }
    running_healthy = {
        line.split("\t")[0]
        for line in ps_all.splitlines()
        if "\t" in line and "Up " in line and "(healthy)" in line
    }
    assert expected_running.issubset(running_healthy), f"Missing healthy containers: {expected_running - running_healthy}"

    # Verify exact route ownership & external security boundaries.
    assert httpx.get(f"{GATEWAY_URL}/metrics", timeout=3.0).status_code == 404
    assert httpx.get(f"{GATEWAY_URL}/internal/v1/reservations", timeout=3.0).status_code == 404
    assert httpx.get(f"{GATEWAY_URL}/", timeout=3.0).status_code == 404
    assert httpx.get(f"{GATEWAY_URL}/health/live", timeout=3.0).json()["status"] == "live"
    assert httpx.get(f"{GATEWAY_URL}/health/ready", timeout=3.0).json()["status"] == "ready"

    r_caps = httpx.get(f"{GATEWAY_URL}/api/v1/flash-sales/capabilities", timeout=3.0)
    assert r_caps.status_code == 200
    assert r_caps.headers.get("x-service-name") == "inventory"
    assert r_caps.json() == {"test_purchases": False}

    # Exact priority override: /api/v1/flash-sales/orders/{uid}/simulate-payment -> order-api!
    r_fpay = httpx.post(f"{GATEWAY_URL}/api/v1/flash-sales/orders/{uuid4()}/simulate-payment", timeout=3.0)
    assert r_fpay.headers.get("x-service-name") == "order"
    assert r_fpay.status_code == 401  # requires auth before reaching M3 404 gate

    # Gateway readiness & fault isolation: stopping order-api does NOT break gateway /health/ready,
    # catalog reads, or inventory reads; restarting order-api recovers automatically via dynamic DNS!
    _run([*WSL, "docker", "stop", "booktrade-bt3-order-api-1"])
    try:
        assert httpx.get(f"{GATEWAY_URL}/health/ready", timeout=3.0).status_code == 200
        assert httpx.get(f"{GATEWAY_URL}/api/v1/books/", timeout=3.0).status_code == 200
        assert httpx.get(f"{GATEWAY_URL}/api/v1/listings/", timeout=3.0).status_code == 200
        r_ord_down = httpx.get(f"{GATEWAY_URL}/api/v1/orders/me", timeout=5.0)
        assert r_ord_down.status_code in (502, 503, 504)
    finally:
        _run([*WSL, "docker", "start", "booktrade-bt3-order-api-1"])
        _wait_healthy("booktrade-bt3-order-api-1")

    recovered = False
    for _ in range(25):
        r_rec = httpx.get(f"{GATEWAY_URL}/api/v1/orders/me", timeout=3.0)
        if r_rec.status_code == 401 and r_rec.headers.get("x-service-name") == "order":
            recovered = True
            break
        time.sleep(0.3)
    assert recovered, "Gateway did not recover order-api route via dynamic DNS"


def test_full_gateway_ordinary_trade_lifecycle_and_high_concurrency_end_to_end():
    """Full 4-service E2E flow strictly through Nginx :18180:
    Auth -> Catalog book create/update -> RabbitMQ projection sync -> Inventory listing & search ->
    Catalog deletion barrier 409 -> 12-way concurrent order storm against stock=4 -> 2 Pivot PAID +
    1 buyer CANCELLED + 1 worker auto-expired -> exact stock conservation & CLI reconciliation exit 0.
    """
    seller_uid, seller_name, seller_tok = _create_verified_user("e4")
    buyer_uid, _, buyer_tok = _create_verified_user("f4")
    sh = {"Authorization": f"Bearer {seller_tok}"}
    bh = {"Authorization": f"Bearer {buyer_tok}"}
    tag = uuid4().hex[:6]
    book_uid: str | None = None
    listing_uid: str | None = None

    try:
        # 1. Create book in Catalog -> wait for RabbitMQ projection sync into inventory_db!
        r_bk = httpx.post(
            f"{GATEWAY_URL}/api/v1/books/",
            headers=sh,
            json={
                "title": f"FourSvc Book {tag}",
                "author": f"Author {tag}",
                "publisher": "BT3 Press",
                "published_date": "2025-05-01",
                "published_date_precision": "day",
                "page_count": 320,
                "language": "zh",
            },
            timeout=5.0,
        )
        assert r_bk.status_code == 201 and r_bk.headers.get("x-service-name") == "catalog", r_bk.text
        book_uid = r_bk.json()["uid"]

        synced = False
        for _ in range(40):
            cnt = _pg_exec(
                "bt3_inventory",
                "inventory_db",
                "BT3_INVENTORY_DB_PASSWORD",
                f"SELECT count(*) FROM book_catalog_projection WHERE book_uid = '{book_uid}';",
            ).stdout.strip()
            if cnt == "1":
                synced = True
                break
            time.sleep(0.2)
        assert synced, "book.upserted.v1 did not sync to inventory_db.book_catalog_projection"

        # 2. Create listing in Inventory (stock=4, price=3800) & verify single-query projection search!
        r_lst = httpx.post(
            f"{GATEWAY_URL}/api/v1/listings/",
            headers=sh,
            json={"book_uid": book_uid, "price_cents": 3800, "stock": 4, "condition": "九成新"},
            timeout=5.0,
        )
        assert r_lst.status_code == 201 and r_lst.headers.get("x-service-name") == "inventory", r_lst.text
        listing_uid = r_lst.json()["uid"]

        r_search = httpx.get(f"{GATEWAY_URL}/api/v1/listings/", params={"q": tag}, timeout=5.0)
        assert r_search.status_code == 200 and r_search.headers.get("x-service-name") == "inventory"
        assert len(r_search.json()["items"]) == 1
        assert r_search.json()["items"][0]["seller_username"] == seller_name

        # 3. Catalog deletion barrier talks to inventory-api -> 409 book_has_listings!
        r_del = httpx.delete(f"{GATEWAY_URL}/api/v1/books/{book_uid}", headers=sh, timeout=5.0)
        assert r_del.status_code == 409 and r_del.json()["error_code"] == "book_has_listings", r_del.text

        # 4. 12-way concurrent order storm against stock=4 strictly through Nginx gateway!
        async def _storm():
            async with httpx.AsyncClient(base_url=GATEWAY_URL, timeout=10.0) as client:
                return await asyncio.gather(
                    *[
                        client.post(
                            "/api/v1/orders/",
                            headers={**bh, "Idempotency-Key": f"e2e-storm-{i}-{uuid4().hex}"},
                            json={"listing_uid": listing_uid, "quantity": 1},
                        )
                        for i in range(12)
                    ]
                )

        storm_resps = asyncio.run(_storm())
        winners = [r.json() for r in storm_resps if r.status_code == 201]
        losers = [r for r in storm_resps if r.status_code == 409]
        assert len(winners) == 4, [r.status_code for r in storm_resps]
        assert len(losers) == 8 and all(r.json()["error_code"] == "insufficient_stock" for r in losers)
        assert all(r.headers.get("x-service-name") == "order" for r in storm_resps)

        # 5. Pay 2 orders (Pivot), cancel 1 order, auto-expire 1 order!
        for idx in (0, 1):
            ouid = winners[idx]["uid"]
            txn = f"txn-e2e-{tag}-{idx}"
            r_pay = httpx.post(
                f"{GATEWAY_URL}/api/v1/orders/payments/simulated",
                headers={"X-Simulated-Payment-Signature": _payment_sig(ouid, txn, 3800)},
                json={"order_uid": ouid, "txn_id": txn, "amount_cents": 3800},
                timeout=5.0,
            )
            assert r_pay.status_code == 200 and r_pay.json()["status"] == "PAID", r_pay.text

        r_canc = httpx.post(f"{GATEWAY_URL}/api/v1/orders/{winners[2]['uid']}/cancel", headers=bh, timeout=5.0)
        assert r_canc.status_code == 200 and r_canc.json()["status"] == "CANCELLED"

        exp_uid = winners[3]["uid"]
        _pg_exec(
            "bt3_order",
            "order_db",
            "BT3_ORDER_DB_PASSWORD",
            f"UPDATE orders SET created_at = now() - interval '20 min', expires_at = now() - interval '5 sec' WHERE uid = '{exp_uid}';",
        )

        # Wait until all 4 orders finish async settlement in both DBs!
        settled = False
        for _ in range(80):
            pending = int(
                _pg_exec(
                    "bt3_order",
                    "order_db",
                    "BT3_ORDER_DB_PASSWORD",
                    f"SELECT count(*) FROM saga_operations WHERE listing_uid = '{listing_uid}' AND status <> 'FAILED' AND settlement_state NOT IN ('COMMITTED', 'RELEASED');",
                ).stdout.strip()
            )
            if pending == 0:
                settled = True
                break
            time.sleep(0.3)
        assert settled, "Not all 4 E2E orders converged to COMMITTED/RELEASED"

        # Verify exact stock: started 4, 2 PAID, 2 CANCELLED -> stock=2, reserved_stock=0!
        r_lst_after = httpx.get(f"{GATEWAY_URL}/api/v1/listings/{listing_uid}", timeout=5.0)
        assert r_lst_after.status_code == 200 and r_lst_after.json()["stock"] == 2
        inv_row = _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"SELECT stock || ':' || reserved_stock FROM listings WHERE uid = '{listing_uid}';",
        ).stdout.strip()
        assert inv_row == "2:0", inv_row

        # 6. Run live cross-service Order <-> Inventory reconciliation CLI -> exit 0!
        rec_proc = _run(
            [*WSL, "docker", "exec", "booktrade-bt3-order-worker-1", "python", "-m", "services.order.reconcile_cli", "reconcile"],
        )
        rec = json.loads(rec_proc.stdout.strip().splitlines()[-1])
        assert rec["ok"] is True, rec
        assert rec["discrepancy_count"] == 0
        assert rec["dangling_reservations_count"] == 0
    finally:
        if listing_uid:
            _pg_exec(
                "bt3_order",
                "order_db",
                "BT3_ORDER_DB_PASSWORD",
                f"DELETE FROM saga_operations WHERE listing_uid = '{listing_uid}'; "
                f"DELETE FROM orders WHERE uid IN (SELECT order_uid FROM order_items WHERE listing_uid = '{listing_uid}');",
                check=False,
            )
            _pg_exec(
                "bt3_inventory",
                "inventory_db",
                "BT3_INVENTORY_DB_PASSWORD",
                f"DELETE FROM inventory_reservations WHERE listing_uid = '{listing_uid}'; "
                f"DELETE FROM listings WHERE uid = '{listing_uid}';",
                check=False,
            )
        if book_uid:
            _pg_exec("bt3_catalog", "catalog_db", "BT3_CATALOG_DB_PASSWORD", f"DELETE FROM books WHERE uid = '{book_uid}';", check=False)
            _pg_exec("bt3_inventory", "inventory_db", "BT3_INVENTORY_DB_PASSWORD", f"DELETE FROM book_catalog_projection WHERE book_uid = '{book_uid}';", check=False)
        _pg_exec("bt3_inventory", "inventory_db", "BT3_INVENTORY_DB_PASSWORD", f"DELETE FROM seller_projection WHERE user_uid IN ('{seller_uid}', '{buyer_uid}');", check=False)
        _pg_exec("bt3_auth", "auth_db", "BT3_AUTH_DB_PASSWORD", f"DELETE FROM users WHERE uid IN ('{seller_uid}', '{buyer_uid}');", check=False)


def test_saga_reconciliation_settlement_redrive_dangling_detection_and_blocked_escalation():
    """Verify operational reconciliation & recovery guarantees:
    A) Stuck PENDING_COMMIT (with failed/missing Outbox) heals via reconcile_cli redrive -> COMMITTED.
    B) Exhausted IN_FLIGHT saga escalates to BLOCKED + reconcile exits 1 (never silently drops/mutates stock).
    C) Dangling orphan RESERVED row in inventory_db is caught by reconcile --stale-seconds 0 (exit 1).
    """
    seller_uid, seller_name, seller_tok = _create_verified_user("g4")
    buyer_uid, _, buyer_tok = _create_verified_user("h4")
    sh = {"Authorization": f"Bearer {seller_tok}"}
    bh = {"Authorization": f"Bearer {buyer_tok}"}
    tag = uuid4().hex[:6]
    book_uid: str | None = None
    listing_uid: str | None = None
    blocked_oid = str(uuid4())
    dangling_oid = str(uuid4())
    dangling_rid = str(uuid4())

    try:
        r_bk = httpx.post(
            f"{GATEWAY_URL}/api/v1/books/",
            headers=sh,
            json={
                "title": f"Audit Book {tag}",
                "author": "Audit Author",
                "publisher": "Pub",
                "published_date": "2025-01-01",
                "language": "zh",
            },
            timeout=5.0,
        )
        assert r_bk.status_code == 201
        book_uid = r_bk.json()["uid"]
        r_lst = httpx.post(
            f"{GATEWAY_URL}/api/v1/listings/",
            headers=sh,
            json={"book_uid": book_uid, "price_cents": 2900, "stock": 5},
            timeout=5.0,
        )
        assert r_lst.status_code == 201
        listing_uid = r_lst.json()["uid"]

        # ---- Fault A: Stuck PENDING_COMMIT whose Outbox failed -> redrive heals cleanly ----
        r_ord = httpx.post(
            f"{GATEWAY_URL}/api/v1/orders/",
            headers={**bh, "Idempotency-Key": f"redrive-{tag}"},
            json={"listing_uid": listing_uid, "quantity": 1},
            timeout=5.0,
        )
        assert r_ord.status_code == 201
        ord_a = r_ord.json()["uid"]
        # Pause order-worker briefly so we can simulate Outbox failing right after Pivot payment!
        _run([*WSL, "docker", "stop", "booktrade-bt3-order-worker-1"])
        try:
            txn_a = f"txn-redrive-{tag}"
            r_pay = httpx.post(
                f"{GATEWAY_URL}/api/v1/orders/payments/simulated",
                headers={"X-Simulated-Payment-Signature": _payment_sig(ord_a, txn_a, 2900)},
                json={"order_uid": ord_a, "txn_id": txn_a, "amount_cents": 2900},
                timeout=5.0,
            )
            assert r_pay.status_code == 200
            # Force the initial CommitReservation Outbox row to FAILED & age the saga row!
            _pg_exec(
                "bt3_order",
                "order_db",
                "BT3_ORDER_DB_PASSWORD",
                f"""
                UPDATE outbox_events SET status = 'FAILED', claim_token = NULL, last_error = 'injected_fail'
                WHERE payload->>'aggregate_id' = '{ord_a}' AND status = 'PENDING';
                UPDATE saga_operations SET updated_at = now() - interval '60 seconds' WHERE order_uid = '{ord_a}';
                """,
            )
            # Run explicit redrive CLI while order-worker is stopped so auto-scan cannot race ahead:
            rd_proc = _run(
                [*WSL, "docker", "exec", "booktrade-bt3-order-api-1", "python", "-m", "services.order.reconcile_cli", "redrive", "--min-age-seconds", "1"],
            )
            rd_data = json.loads(rd_proc.stdout.strip().splitlines()[-1])
            assert rd_data["redriven"] >= 1, rd_data
        finally:
            _run([*WSL, "docker", "start", "booktrade-bt3-order-worker-1"])
            _wait_healthy("booktrade-bt3-order-worker-1")

        # After order-worker resumes, the re-enqueued CommitReservation converges to COMPLETED:COMMITTED!
        healed = False
        for _ in range(40):
            s_row = _pg_exec(
                "bt3_order",
                "order_db",
                "BT3_ORDER_DB_PASSWORD",
                f"SELECT status || ':' || settlement_state FROM saga_operations WHERE order_uid = '{ord_a}';",
            ).stdout.strip()
            r_row = _pg_exec(
                "bt3_inventory",
                "inventory_db",
                "BT3_INVENTORY_DB_PASSWORD",
                f"SELECT status FROM inventory_reservations WHERE order_uid = '{ord_a}';",
            ).stdout.strip()
            if s_row == "COMPLETED:COMMITTED" and r_row == "COMMITTED":
                healed = True
                break
            time.sleep(0.25)
        assert healed, "Stuck PENDING_COMMIT did not heal via redrive"

        # ---- Fault B: Recovery-budget exhaustion -> BLOCKED escalation + reconcile exit 1 ----
        _pg_exec(
            "bt3_order",
            "order_db",
            "BT3_ORDER_DB_PASSWORD",
            f"""
            INSERT INTO saga_operations (
                saga_id, order_uid, reservation_id, kind, buyer_uid, idempotency_key,
                listing_uid, quantity, request_hash, status, step, settlement_state,
                attempts, next_retry_at
            ) VALUES (
                '{uuid4()}', '{blocked_oid}', '{uuid4()}', 'ORDINARY_ORDER', '{buyer_uid}', 'k-blk-{tag}',
                '{listing_uid}', 1, '{'d'*64}', 'IN_FLIGHT', 'RESERVING', 'NONE',
                8, now() - interval '1 second'
            );
            """,
        )
        became_blocked = False
        for _ in range(40):
            st = _pg_exec(
                "bt3_order",
                "order_db",
                "BT3_ORDER_DB_PASSWORD",
                f"SELECT status || ':' || settlement_state FROM saga_operations WHERE order_uid = '{blocked_oid}';",
            ).stdout.strip()
            if st == "BLOCKED:BLOCKED":
                became_blocked = True
                break
            time.sleep(0.25)
        assert became_blocked, "Exhausted saga did not escalate to BLOCKED"

        rec_blk = _run(
            [*WSL, "docker", "exec", "booktrade-bt3-order-worker-1", "python", "-m", "services.order.reconcile_cli", "reconcile"],
            check=False,
        )
        assert rec_blk.returncode == 1
        rec_blk_json = json.loads(rec_blk.stdout.strip().splitlines()[-1])
        assert rec_blk_json["ok"] is False and rec_blk_json["order"]["blocked_sagas"] >= 1
        _pg_exec("bt3_order", "order_db", "BT3_ORDER_DB_PASSWORD", f"DELETE FROM saga_operations WHERE order_uid = '{blocked_oid}';")

        # ---- Fault C: Dangling stale RESERVED in inventory_db with no Order -> detected exit 1 ----
        _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"""
            UPDATE listings SET stock = stock - 1, reserved_stock = reserved_stock + 1 WHERE uid = '{listing_uid}';
            INSERT INTO inventory_reservations (
                reservation_id, order_uid, buyer_uid, listing_uid, quantity, unit_price_cents,
                book_uid, seller_uid, book_title, status, cancel_tombstone, created_at, updated_at
            ) VALUES (
                '{dangling_rid}', '{dangling_oid}', '{buyer_uid}', '{listing_uid}', 1, 2900,
                '{book_uid}', '{seller_uid}', 'Audit Book {tag}', 'RESERVED', false,
                now() - interval '2 hours', now() - interval '2 hours'
            );
            """,
        )
        rec_dang = _run(
            [*WSL, "docker", "exec", "booktrade-bt3-order-worker-1", "python", "-m", "services.order.reconcile_cli", "reconcile", "--stale-seconds", "60"],
            check=False,
        )
        assert rec_dang.returncode == 1
        rec_dang_json = json.loads(rec_dang.stdout.strip().splitlines()[-1])
        assert rec_dang_json["ok"] is False
        assert rec_dang_json["dangling_reservations_count"] >= 1
        assert any(x["reservation_id"] == dangling_rid for x in rec_dang_json["dangling_reservations_sample"])

        # Remove injected orphan & confirm clean reconcile exits 0!
        _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"""
            DELETE FROM inventory_reservations WHERE reservation_id = '{dangling_rid}';
            UPDATE listings SET stock = stock + 1, reserved_stock = reserved_stock - 1 WHERE uid = '{listing_uid}';
            """,
        )
        rec_clean = _run(
            [*WSL, "docker", "exec", "booktrade-bt3-order-worker-1", "python", "-m", "services.order.reconcile_cli", "reconcile"],
        )
        assert json.loads(rec_clean.stdout.strip().splitlines()[-1])["ok"] is True
    finally:
        _run([*WSL, "docker", "start", "booktrade-bt3-order-worker-1"], check=False)
        _pg_exec("bt3_order", "order_db", "BT3_ORDER_DB_PASSWORD", f"DELETE FROM saga_operations WHERE order_uid = '{blocked_oid}';", check=False)
        _pg_exec("bt3_inventory", "inventory_db", "BT3_INVENTORY_DB_PASSWORD", f"DELETE FROM inventory_reservations WHERE reservation_id = '{dangling_rid}';", check=False)
        if listing_uid:
            _pg_exec(
                "bt3_order",
                "order_db",
                "BT3_ORDER_DB_PASSWORD",
                f"DELETE FROM saga_operations WHERE listing_uid = '{listing_uid}'; "
                f"DELETE FROM orders WHERE uid IN (SELECT order_uid FROM order_items WHERE listing_uid = '{listing_uid}');",
                check=False,
            )
            _pg_exec(
                "bt3_inventory",
                "inventory_db",
                "BT3_INVENTORY_DB_PASSWORD",
                f"DELETE FROM inventory_reservations WHERE listing_uid = '{listing_uid}'; "
                f"DELETE FROM listings WHERE uid = '{listing_uid}';",
                check=False,
            )
        if book_uid:
            _pg_exec("bt3_catalog", "catalog_db", "BT3_CATALOG_DB_PASSWORD", f"DELETE FROM books WHERE uid = '{book_uid}';", check=False)
            _pg_exec("bt3_inventory", "inventory_db", "BT3_INVENTORY_DB_PASSWORD", f"DELETE FROM book_catalog_projection WHERE book_uid = '{book_uid}';", check=False)
        _pg_exec("bt3_inventory", "inventory_db", "BT3_INVENTORY_DB_PASSWORD", f"DELETE FROM seller_projection WHERE user_uid IN ('{seller_uid}', '{buyer_uid}');", check=False)
        _pg_exec("bt3_auth", "auth_db", "BT3_AUTH_DB_PASSWORD", f"DELETE FROM users WHERE uid IN ('{seller_uid}', '{buyer_uid}');", check=False)
