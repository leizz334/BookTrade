"""BT3-M3-T2 verification: Ordinary order sync idempotent reservation RPC, persist-first Saga,
202 unknown-path recovery (Order crash after reserve, real Inventory outage & auto-heal, safe
tombstone abandonment), and concurrent idempotency / anti-oversell across Order <-> Inventory.
"""

from __future__ import annotations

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


def _m3_running() -> bool:
    ps = _run([*WSL, "docker", "ps", "--filter", "name=booktrade-bt3-", "--format", "{{.Names}}"], check=False).stdout
    return "booktrade-bt3-order-api-1" in ps and "booktrade-bt3-inventory-api-1" in ps


pytestmark = pytest.mark.skipif(
    not _m3_running(),
    reason="booktrade-bt3 order-api and inventory-api are not running",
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
    """Create & verify a real user via Auth through the live gateway and return (uid, username, access_token)."""
    tag = uuid4().hex[:5]
    uname = f"{prefix}{tag}"[:8]
    email = f"{uname}@example.org"
    r_up = httpx.post(
        f"{GATEWAY_URL}/api/v1/auth/signup",
        json={
            "first_name": "M3",
            "last_name": "User",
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


def _seed_inventory_listing(
    *, book_uid: str, seller_uid: str, seller_name: str, title: str, price_cents: int, stock: int, status: str = "ACTIVE"
) -> str:
    listing_uid = str(uuid4())
    _pg_exec(
        "bt3_inventory",
        "inventory_db",
        "BT3_INVENTORY_DB_PASSWORD",
        f"""
        INSERT INTO book_catalog_projection (book_uid, title, author, publisher, published_date, language, source_version)
        VALUES ('{book_uid}', '{title}', 'Author', 'Pub', '2025-01-01', 'zh', 1)
        ON CONFLICT (book_uid) DO NOTHING;
        INSERT INTO seller_projection (user_uid, username, is_verified, source_version)
        VALUES ('{seller_uid}', '{seller_name}', true, 1)
        ON CONFLICT (user_uid) DO NOTHING;
        INSERT INTO listings (uid, book_uid, seller_uid, price_cents, stock, reserved_stock, flash_stock, status)
        VALUES ('{listing_uid}', '{book_uid}', '{seller_uid}', {price_cents}, {stock}, 0, 0, '{status}');
        """,
    )
    return listing_uid


def _cleanup_test_data(
    *,
    order_uids: list[str],
    listing_uids: list[str],
    book_uids: list[str],
    user_uids: list[str],
) -> None:
    if order_uids:
        in_ord = ",".join(f"'{u}'" for u in order_uids)
        _pg_exec(
            "bt3_order",
            "order_db",
            "BT3_ORDER_DB_PASSWORD",
            f"DELETE FROM saga_operations WHERE order_uid IN ({in_ord}); DELETE FROM orders WHERE uid IN ({in_ord});",
            check=False,
        )
        _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"DELETE FROM inventory_reservations WHERE order_uid IN ({in_ord});",
            check=False,
        )
    if listing_uids:
        in_lst = ",".join(f"'{u}'" for u in listing_uids)
        _pg_exec(
            "bt3_order",
            "order_db",
            "BT3_ORDER_DB_PASSWORD",
            f"DELETE FROM saga_operations WHERE listing_uid IN ({in_lst}); "
            f"DELETE FROM orders WHERE uid IN (SELECT order_uid FROM order_items WHERE listing_uid IN ({in_lst}));",
            check=False,
        )
        _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"DELETE FROM inventory_reservations WHERE listing_uid IN ({in_lst}); DELETE FROM listings WHERE uid IN ({in_lst});",
            check=False,
        )
    if book_uids:
        in_bk = ",".join(f"'{u}'" for u in book_uids)
        _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"DELETE FROM book_catalog_projection WHERE book_uid IN ({in_bk});",
            check=False,
        )
    if user_uids:
        in_u = ",".join(f"'{u}'" for u in user_uids)
        _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"DELETE FROM seller_projection WHERE user_uid IN ({in_u});",
            check=False,
        )
        _pg_exec(
            "bt3_trade",
            "trade_db",
            "BT3_TRADE_DB_PASSWORD",
            f"DELETE FROM seller_projection WHERE user_uid IN ({in_u});",
            check=False,
        )
        _pg_exec(
            "bt3_auth",
            "auth_db",
            "BT3_AUTH_DB_PASSWORD",
            f"DELETE FROM users WHERE uid IN ({in_u});",
            check=False,
        )


def test_ordinary_order_sync_fast_path_idempotency_and_explicit_rejections():
    """Verify sync 201/200 fast path, 8-way same-key race, 409 conflict, 404/403/409 explicit rejections
    without polluting order_db.orders, and 10-way concurrent anti-oversell across Order -> Inventory.
    """
    seller_uid, seller_name, seller_tok = _create_verified_user("s2")
    buyer_uid, _, buyer_tok = _create_verified_user("b2")
    book_uid = str(uuid4())
    tag = uuid4().hex[:6]
    active_listing = _seed_inventory_listing(
        book_uid=book_uid,
        seller_uid=seller_uid,
        seller_name=seller_name,
        title=f"Saga Fast Book {tag}",
        price_cents=5100,
        stock=5,
        status="ACTIVE",
    )
    inactive_listing = _seed_inventory_listing(
        book_uid=book_uid,
        seller_uid=seller_uid,
        seller_name=seller_name,
        title=f"Saga Fast Book {tag}",
        price_cents=5100,
        stock=5,
        status="INACTIVE",
    )

    try:
        driver = f"""
import asyncio, json
from uuid import uuid4
import httpx

async def main():
    async with httpx.AsyncClient(base_url="http://order-api:8000", timeout=5.0) as client:
        bh = {{"Authorization": "Bearer {buyer_tok}"}}
        sh = {{"Authorization": "Bearer {seller_tok}"}}

        # 1. Normal fast path: 201 Created PENDING_PAYMENT with immutable snapshot.
        key1 = f"t2-fast-{{uuid4().hex}}"
        r1 = await client.post("/api/v1/orders/", headers={{**bh, "Idempotency-Key": key1}}, json={{"listing_uid": "{active_listing}", "quantity": 2}})
        assert r1.status_code == 201, r1.text
        o1 = r1.json()
        assert o1["status"] == "PENDING_PAYMENT"
        assert o1["item"]["book_title"] == "Saga Fast Book {tag}"
        assert o1["item"]["unit_price_cents"] == 5100
        assert o1["item"]["total_cents"] == 10200
        assert o1["expires_at"] is not None

        # 2. Same key replay -> 200 OK same order_uid; same key diff quantity -> 409 idempotency_conflict.
        r1_rep = await client.post("/api/v1/orders/", headers={{**bh, "Idempotency-Key": key1}}, json={{"listing_uid": "{active_listing}", "quantity": 2}})
        assert r1_rep.status_code == 200 and r1_rep.json()["uid"] == o1["uid"]

        r1_conf = await client.post("/api/v1/orders/", headers={{**bh, "Idempotency-Key": key1}}, json={{"listing_uid": "{active_listing}", "quantity": 1}})
        assert r1_conf.status_code == 409 and r1_conf.json()["error_code"] == "idempotency_conflict"

        # 3. 8-way concurrent same-key storm -> single reservation & single order (stock 3 -> 2)!
        key_race = f"t2-same-{{uuid4().hex}}"
        race_resps = await asyncio.gather(*[
            client.post("/api/v1/orders/", headers={{**bh, "Idempotency-Key": key_race}}, json={{"listing_uid": "{active_listing}", "quantity": 1}})
            for _ in range(8)
        ])
        assert all(r.status_code in (200, 201, 202) for r in race_resps), [r.status_code for r in race_resps]
        assert len({{r.json()["uid"] for r in race_resps}}) == 1
        race_uid = race_resps[0].json()["uid"]
        # Confirm it converged to PENDING_PAYMENT
        r_race_get = await client.get(f"/api/v1/orders/{{race_uid}}", headers=bh)
        assert r_race_get.status_code == 200 and r_race_get.json()["status"] == "PENDING_PAYMENT"

        # 4. Explicit rejections (404 missing, 403 self-purchase, 409 inactive, 409 insufficient stock).
        r_404 = await client.post("/api/v1/orders/", headers={{**bh, "Idempotency-Key": f"k404-{{uuid4().hex}}"}}, json={{"listing_uid": str(uuid4()), "quantity": 1}})
        assert r_404.status_code == 404 and r_404.json()["error_code"] == "listing_not_found"

        r_self = await client.post("/api/v1/orders/", headers={{**sh, "Idempotency-Key": f"kself-{{uuid4().hex}}"}}, json={{"listing_uid": "{active_listing}", "quantity": 1}})
        assert r_self.status_code == 403 and r_self.json()["error_code"] == "self_purchase"

        k_inact = f"kinact-{{uuid4().hex}}"
        r_inact = await client.post("/api/v1/orders/", headers={{**bh, "Idempotency-Key": k_inact}}, json={{"listing_uid": "{inactive_listing}", "quantity": 1}})
        assert r_inact.status_code == 409 and r_inact.json()["error_code"] == "listing_inactive"
        # Replaying explicit rejection key returns identical 409 error consistently!
        r_inact_rep = await client.post("/api/v1/orders/", headers={{**bh, "Idempotency-Key": k_inact}}, json={{"listing_uid": "{inactive_listing}", "quantity": 1}})
        assert r_inact_rep.status_code == 409 and r_inact_rep.json()["error_code"] == "listing_inactive"

        # 5. 10-way distinct concurrent orders competing for remaining 2 units -> EXACTLY 2 succeed, 8 409!
        storm = await asyncio.gather(*[
            client.post("/api/v1/orders/", headers={{**bh, "Idempotency-Key": f"kstorm-{{i}}-{{uuid4().hex}}"}}, json={{"listing_uid": "{active_listing}", "quantity": 1}})
            for i in range(10)
        ])
        created = [r for r in storm if r.status_code == 201]
        rejected = [r for r in storm if r.status_code == 409]
        assert len(created) == 2, [r.status_code for r in storm]
        assert len(rejected) == 8 and all(r.json()["error_code"] == "insufficient_stock" for r in rejected)

        print(json.dumps({{"ok": True, "created_count": len(created), "k_inact": k_inact}}))

asyncio.run(main())
"""
        out = _py_in("booktrade-bt3-order-api-1", driver)
        res = json.loads(out.splitlines()[-1])
        assert res["ok"] is True

        # Verify zero failed orders polluted order_db.orders, while saga_operations recorded FAILED!
        ord_cnt = _pg_exec(
            "bt3_order",
            "order_db",
            "BT3_ORDER_DB_PASSWORD",
            f"SELECT count(*) FROM order_items WHERE listing_uid IN ('{active_listing}', '{inactive_listing}');",
        ).stdout.strip()
        assert ord_cnt == "4", f"Expected exactly 4 official orders (1+1+2), got {ord_cnt}"

        failed_sagas = _pg_exec(
            "bt3_order",
            "order_db",
            "BT3_ORDER_DB_PASSWORD",
            f"SELECT count(*) FROM saga_operations WHERE listing_uid IN ('{active_listing}', '{inactive_listing}') AND status = 'FAILED';",
        ).stdout.strip()
        assert int(failed_sagas) == 10, f"Expected 10 FAILED sagas (1 self + 1 inactive + 8 insufficient), got {failed_sagas}"

        # Verify failed saga can be queried via GET /api/v1/orders/{order_uid} returning status='FAILED' + failure_code!
        inact_order_uid = _pg_exec(
            "bt3_order",
            "order_db",
            "BT3_ORDER_DB_PASSWORD",
            f"SELECT order_uid FROM saga_operations WHERE idempotency_key = '{res['k_inact']}';",
        ).stdout.strip()
        failed_view = json.loads(
            _py_in(
                "booktrade-bt3-order-api-1",
                f"""
import httpx, json
r = httpx.get("http://order-api:8000/api/v1/orders/{inact_order_uid}", headers={{"Authorization": "Bearer {buyer_tok}"}}, timeout=3.0)
print(json.dumps({{"status_code": r.status_code, "body": r.json()}}))
""",
            ).splitlines()[-1]
        )
        assert failed_view["status_code"] == 200
        assert failed_view["body"]["status"] == "FAILED"
        assert failed_view["body"]["failure_code"] == "LISTING_INACTIVE"
        assert failed_view["body"]["item"] is None

        # Verify exact inventory conservation: stock=0, reserved_stock=5!
        stock_row = _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"SELECT stock || ':' || reserved_stock FROM listings WHERE uid = '{active_listing}';",
        ).stdout.strip()
        assert stock_row == "0:5", stock_row
    finally:
        _cleanup_test_data(
            order_uids=[],
            listing_uids=[active_listing, inactive_listing],
            book_uids=[book_uid],
            user_uids=[seller_uid, buyer_uid],
        )


def test_unknown_202_recovery_crash_after_reserve_outage_heal_and_tombstone_abandon():
    """Verify all three BT3-M3-T2 unknown-outcome Saga recovery paths on live containers:
    A) Order crashes AFTER Inventory reserved -> 202 PROCESSING -> order-worker probes RESERVED -> PENDING_PAYMENT.
    B) Real inventory-api outage during POST /orders -> 202 PROCESSING (no blind cancel!) -> restart -> PENDING_PAYMENT.
    C) Unreachable/missing reservation past retry budget -> cancel tombstone -> CANCELLED + late reserve blocked 409.
    """
    seller_uid, seller_name, _ = _create_verified_user("s3")
    buyer_uid, _, buyer_tok = _create_verified_user("b3")
    book_uid = str(uuid4())
    tag = uuid4().hex[:6]
    listing_uid = _seed_inventory_listing(
        book_uid=book_uid,
        seller_uid=seller_uid,
        seller_name=seller_name,
        title=f"Saga Recover Book {tag}",
        price_cents=6400,
        stock=5,
        status="ACTIVE",
    )
    created_orders: list[str] = []

    try:
        # ---- Scenario A: Inventory RESERVED already, Order crashed before creating official orders row ----
        order_a = str(uuid4())
        created_orders.append(order_a)
        key_a = f"t2-crash-{uuid4().hex}"
        setup_a = _py_in(
            "booktrade-bt3-order-api-1",
            f"""
import asyncio, json, os
from uuid import UUID
from bt_common.http_client import InternalHTTPClient, TimeoutProfile
from services.order.service import reservation_id_for_order, request_fingerprint
from services.order.schemas import OrderCreateModel

async def main():
    ouid = UUID("{order_a}")
    rid = reservation_id_for_order(ouid)
    fp = request_fingerprint(OrderCreateModel(listing_uid=UUID("{listing_uid}"), quantity=1))
    client = InternalHTTPClient(
        caller_service="order",
        target_service="inventory",
        base_url="http://inventory-api:8000",
        internal_secret=lambda: os.environ["INTERNAL_SERVICE_SECRET"],
        timeout=TimeoutProfile(connect=0.5, read=2.0, write=0.5, pool=0.5),
    )
    try:
        r = await client.post("/internal/v1/reservations", json_body={{
            "reservation_id": str(rid),
            "order_uid": str(ouid),
            "buyer_uid": "{buyer_uid}",
            "listing_uid": "{listing_uid}",
            "quantity": 1,
        }})
        assert r.status_code == 200, r.text
        print(json.dumps({{"rid": str(rid), "fp": fp}}))
    finally:
        await client.aclose()

asyncio.run(main())
""",
        )
        meta_a = json.loads(setup_a.splitlines()[-1])

        # Insert only IN_FLIGHT saga_operations (simulating Order process crash right after Inventory committed!).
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
                '{uuid4()}', '{order_a}', '{meta_a["rid"]}', 'ORDINARY_ORDER', '{buyer_uid}', '{key_a}',
                '{listing_uid}', 1, '{meta_a["fp"]}', 'IN_FLIGHT', 'RESERVING', 'NONE',
                0, now() + interval '60 seconds'
            );
            """,
        )

        # Before recovery runs: replay POST /orders returns 202 PROCESSING, GET /orders/{uid} returns PROCESSING!
        pre_a = json.loads(
            _py_in(
                "booktrade-bt3-order-api-1",
                f"""
import httpx, json
bh = {{"Authorization": "Bearer {buyer_tok}"}}
r_post = httpx.post("http://order-api:8000/api/v1/orders/", headers={{**bh, "Idempotency-Key": "{key_a}"}}, json={{"listing_uid": "{listing_uid}", "quantity": 1}}, timeout=3.0)
r_get = httpx.get("http://order-api:8000/api/v1/orders/{order_a}", headers=bh, timeout=3.0)
r_me = httpx.get("http://order-api:8000/api/v1/orders/me", headers=bh, timeout=3.0)
print(json.dumps({{"post_code": r_post.status_code, "post": r_post.json(), "get": r_get.json(), "me_uids": [x["uid"] for x in r_me.json()["items"]]}}))
""",
            ).splitlines()[-1]
        )
        assert pre_a["post_code"] == 202
        assert pre_a["post"]["status"] == "PROCESSING"
        assert pre_a["post"]["item"] is None
        assert pre_a["post"]["expires_at"] is None
        assert pre_a["get"]["status"] == "PROCESSING"
        assert order_a in pre_a["me_uids"]

        # Make saga due now -> live order-worker probes Inventory GET /reservations/{rid} and creates official order!
        _pg_exec(
            "bt3_order",
            "order_db",
            "BT3_ORDER_DB_PASSWORD",
            f"UPDATE saga_operations SET next_retry_at = now() - interval '1 second' WHERE order_uid = '{order_a}';",
        )
        converged_a = None
        for _ in range(40):
            body = json.loads(
                _py_in(
                    "booktrade-bt3-order-api-1",
                    f'import httpx, json; r=httpx.get("http://order-api:8000/api/v1/orders/{order_a}", headers={{"Authorization": "Bearer {buyer_tok}"}}, timeout=3.0); print(json.dumps(r.json()))',
                ).splitlines()[-1]
            )
            if body["status"] == "PENDING_PAYMENT":
                converged_a = body
                break
            time.sleep(0.25)
        assert converged_a is not None, "Scenario A saga did not converge to PENDING_PAYMENT"
        assert converged_a["item"]["book_title"] == f"Saga Recover Book {tag}"
        assert converged_a["expires_at"] is not None

        # ---- Scenario B: Real inventory-api outage during POST /orders -> 202 -> restart -> auto-heal ----
        key_b = f"t2-outage-{uuid4().hex}"
        _run([*WSL, "docker", "stop", "booktrade-bt3-inventory-api-1"])
        try:
            outage_resp = json.loads(
                _py_in(
                    "booktrade-bt3-order-api-1",
                    f"""
import httpx, json
r = httpx.post(
    "http://order-api:8000/api/v1/orders/",
    headers={{"Authorization": "Bearer {buyer_tok}", "Idempotency-Key": "{key_b}"}},
    json={{"listing_uid": "{listing_uid}", "quantity": 1}},
    timeout=5.0,
)
print(json.dumps({{"status_code": r.status_code, "body": r.json()}}))
""",
                ).splitlines()[-1]
            )
            assert outage_resp["status_code"] == 202, outage_resp
            assert outage_resp["body"]["status"] == "PROCESSING"
            order_b = outage_resp["body"]["uid"]
            created_orders.append(order_b)

            # Verify Order did NOT blindly emit ReleaseReservation during transient RPC failure!
            rel_cnt = _pg_exec(
                "bt3_order",
                "order_db",
                "BT3_ORDER_DB_PASSWORD",
                f"SELECT count(*) FROM outbox_events WHERE event_type = 'inventory.release_reservation.v1' AND payload->>'aggregate_id' = '{order_b}';",
            ).stdout.strip()
            assert rel_cnt == "0", f"Order blindly emitted ReleaseReservation on RPC failure: {rel_cnt}"
        finally:
            _run([*WSL, "docker", "start", "booktrade-bt3-inventory-api-1"])
            for _ in range(30):
                st = _run(
                    [*WSL, "docker", "inspect", "-f", "{{.State.Health.Status}}", "booktrade-bt3-inventory-api-1"],
                    check=False,
                ).stdout.strip()
                if st == "healthy":
                    break
                time.sleep(0.5)

        # Expedite next_retry_at so worker heals Scenario B quickly once inventory-api is back healthy!
        _pg_exec(
            "bt3_order",
            "order_db",
            "BT3_ORDER_DB_PASSWORD",
            f"UPDATE saga_operations SET next_retry_at = now() - interval '1 second', attempts = 0 WHERE order_uid = '{order_b}';",
        )
        converged_b = None
        for _ in range(40):
            body = json.loads(
                _py_in(
                    "booktrade-bt3-order-api-1",
                    f'import httpx, json; r=httpx.get("http://order-api:8000/api/v1/orders/{order_b}", headers={{"Authorization": "Bearer {buyer_tok}"}}, timeout=3.0); print(json.dumps(r.json()))',
                ).splitlines()[-1]
            )
            if body["status"] == "PENDING_PAYMENT":
                converged_b = body
                break
            time.sleep(0.25)
        assert converged_b is not None, "Scenario B saga did not auto-heal to PENDING_PAYMENT after inventory-api restart"
        assert converged_b["item"]["unit_price_cents"] == 6400

        # ---- Scenario C: Abandonment after reserve-retry window -> cancel tombstone -> CANCELLED ----
        order_c = str(uuid4())
        created_orders.append(order_c)
        rid_c = _py_in(
            "booktrade-bt3-order-api-1",
            f'from uuid import UUID; from services.order.service import reservation_id_for_order; print(reservation_id_for_order(UUID("{order_c}")))',
        ).splitlines()[-1]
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
                '{uuid4()}', '{order_c}', '{rid_c}', 'ORDINARY_ORDER', '{buyer_uid}', 'k-aband-{tag}',
                '{listing_uid}', 1, '{meta_a["fp"]}', 'IN_FLIGHT', 'RESERVING', 'NONE',
                2, now() - interval '1 second'
            );
            """,
        )
        cancelled_c = False
        for _ in range(50):
            row = _pg_exec(
                "bt3_order",
                "order_db",
                "BT3_ORDER_DB_PASSWORD",
                f"SELECT status || ':' || settlement_state FROM saga_operations WHERE order_uid = '{order_c}';",
            ).stdout.strip()
            if row == "CANCELLED:RELEASED":
                cancelled_c = True
                break
            time.sleep(0.25)
        assert cancelled_c, "Scenario C did not converge via cancel tombstone to CANCELLED:RELEASED"

        # Confirm tombstone exists in inventory_db and stock was untouched by Scenario C (5 - 1(A) - 1(B) = 3)!
        stock_final = _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"SELECT stock || ':' || reserved_stock FROM listings WHERE uid = '{listing_uid}';",
        ).stdout.strip()
        assert stock_final == "3:2", f"Expected stock=3, reserved=2; got {stock_final}"
        tomb_row = _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"SELECT status || ':' || cancel_tombstone FROM inventory_reservations WHERE reservation_id = '{rid_c}';",
        ).stdout.strip()
        assert tomb_row == "RELEASED:true", tomb_row
    finally:
        _run([*WSL, "docker", "start", "booktrade-bt3-inventory-api-1"], check=False)
        _cleanup_test_data(
            order_uids=created_orders,
            listing_uids=[listing_uid],
            book_uids=[book_uid],
            user_uids=[seller_uid, buyer_uid],
        )
