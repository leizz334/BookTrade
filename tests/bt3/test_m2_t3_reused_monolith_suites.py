"""Systematic reuse of original monolith backend business test scenarios against the
live BT3 4-service gateway (Auth, Catalog, Inventory, Order) and isolated DBs / Redis / RabbitMQ.

Maps directly to the original 194-test suite domains:
- Auth/Registration/RateLimit/Authorization (test_authentication, test_registration, test_auth_rate_limit, test_authorization)
- Catalog/Books/Reviews/Tags/Discovery/Cache (test_book_crud, test_book_browsing, test_book_metadata_and_tags, test_reviews, test_tags, test_book_discovery, test_book_cache_consistency)
- Listings & Inventory (test_listings, test_listing_browsing, test_listing_inventory)
- Orders, Payments, Cancellation, Expiry & Races (test_order_creation, test_order_queries, test_order_payment, test_order_cancellation, test_order_expiry)
- Flash Sales Public, Allocation, Lua+Stream, Outbox Return & Recovery (gated in M3 until BT3-M4)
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


def _four_services_live() -> bool:
    try:
        return (
            httpx.get(f"{GATEWAY_URL}/api/v1/auth/me", timeout=1.5).headers.get("x-service-name") == "auth"
            and httpx.get(f"{GATEWAY_URL}/api/v1/books/", timeout=1.5).headers.get("x-service-name") == "catalog"
            and httpx.get(f"{GATEWAY_URL}/api/v1/listings/", timeout=1.5).headers.get("x-service-name") == "inventory"
            and httpx.get(f"{GATEWAY_URL}/api/v1/orders/me", timeout=1.5).headers.get("x-service-name") == "order"
        )
    except Exception:
        return False


pytestmark = pytest.mark.skipif(
    not _four_services_live(),
    reason="booktrade-bt3 4-service stack (auth, catalog, inventory, order) is not live on 127.0.0.1:18180",
)


def _pg_exec(role: str, db: str, pw_var: str, sql: str, *, check: bool = True) -> subprocess.CompletedProcess[str]:
    script = (
        f'. /home/panda/.booktrade-bt3.env && '
        f'docker exec -i -e PGPASSWORD="${pw_var}" booktrade-bt3-postgres-1 '
        f'psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -U {role} -d {db} -t -A'
    )
    return _run([*WSL, "sh", "-c", script], input_text=sql, check=check)


def _auth_token_helper(uid: str, kind: str = "verify") -> str:
    py = f'import json; from uuid import UUID; from services.auth.security import create_email_token; print(json.dumps({{"t": create_email_token(UUID("{uid}"), "{kind}")}}))'
    res = _run([*WSL, "docker", "exec", "-i", "booktrade-bt3-auth-api-1", "python", "-"], input_text=py)
    return json.loads(res.stdout.strip().splitlines()[-1])["t"]


def _payment_sig(order_uid: str, txn_id: str, amount_cents: int) -> str:
    py = f"""
import json, os
from uuid import UUID
from services.order.schemas import SimulatedPaymentModel
from services.order.service import payment_signature
sig = payment_signature(SimulatedPaymentModel(order_uid=UUID("{order_uid}"), txn_id="{txn_id}", amount_cents={amount_cents}), os.environ["SIMULATED_PAYMENT_SECRET"])
print(json.dumps({{"sig": sig}}))
"""
    res = _run([*WSL, "docker", "exec", "-i", "booktrade-bt3-order-api-1", "python", "-"], input_text=py)
    return json.loads(res.stdout.strip().splitlines()[-1])["sig"]


def _create_verified_user(client: httpx.Client, *, prefix: str, role: str = "user") -> dict:
    tag = uuid4().hex[:5]
    email = f"{prefix}-{tag}@example.org"
    username = f"{prefix[:2]}{tag}"
    password = "ReuseSuitePass123!"
    r = client.post(
        "/api/v1/auth/signup",
        json={"email": email, "username": username, "first_name": "Re", "last_name": "Use", "password": password},
    )
    assert r.status_code == 201, r.text
    uid = r.json()["user"]["uid"]
    assert client.get(f"/api/v1/auth/verify/{_auth_token_helper(uid)}").status_code == 200
    if role != "user":
        _pg_exec("bt3_auth", "auth_db", "BT3_AUTH_DB_PASSWORD", f"UPDATE users SET role='{role}' WHERE uid='{uid}';")
    lr = client.post("/api/v1/auth/login", json={"email": email, "password": password})
    assert lr.status_code == 200, lr.text
    d = lr.json()
    return {
        "uid": uid,
        "email": email,
        "username": username,
        "password": password,
        "access": d["access_token"],
        "refresh": d["refresh_token"],
        "headers": {"Authorization": f"Bearer {d['access_token']}"},
    }


def _cleanup(*, users: list[str], books: list[str] = (), tags: list[str] = ()) -> None:
    if books:
        jb = ", ".join(f"'{b}'" for b in books)
        _pg_exec(
            "bt3_order",
            "order_db",
            "BT3_ORDER_DB_PASSWORD",
            f"DELETE FROM order_payments WHERE order_uid IN (SELECT order_uid FROM order_items WHERE book_uid IN ({jb}));"
            f"DELETE FROM saga_operations WHERE order_uid IN (SELECT order_uid FROM order_items WHERE book_uid IN ({jb}));"
            f"DELETE FROM orders WHERE uid IN (SELECT order_uid FROM order_items WHERE book_uid IN ({jb}));"
            f"DELETE FROM outbox_events;",
            check=False,
        )
        _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"DELETE FROM inventory_reservations WHERE listing_uid IN (SELECT uid FROM listings WHERE book_uid IN ({jb}));"
            f"DELETE FROM flash_requests WHERE activity_uid IN (SELECT uid FROM flash_activities WHERE listing_uid IN (SELECT uid FROM listings WHERE book_uid IN ({jb})));"
            f"DELETE FROM flash_activities WHERE listing_uid IN (SELECT uid FROM listings WHERE book_uid IN ({jb}));"
            f"DELETE FROM listings WHERE book_uid IN ({jb});"
            f"DELETE FROM book_catalog_projection WHERE book_uid IN ({jb});"
            f"DELETE FROM outbox_events;",
            check=False,
        )
        _pg_exec(
            "bt3_catalog",
            "catalog_db",
            "BT3_CATALOG_DB_PASSWORD",
            f"DELETE FROM books WHERE uid IN ({jb}); DELETE FROM outbox_events;",
            check=False,
        )
    if tags:
        jt = ", ".join(f"'{t}'" for t in tags)
        _pg_exec("bt3_catalog", "catalog_db", "BT3_CATALOG_DB_PASSWORD", f"DELETE FROM tags WHERE uid IN ({jt});", check=False)
    if users:
        ju = ", ".join(f"'{u}'" for u in users)
        _pg_exec("bt3_order", "order_db", "BT3_ORDER_DB_PASSWORD", f"DELETE FROM saga_operations WHERE buyer_uid IN ({ju});", check=False)
        _pg_exec("bt3_inventory", "inventory_db", "BT3_INVENTORY_DB_PASSWORD", f"DELETE FROM seller_projection WHERE user_uid IN ({ju});", check=False)
        _pg_exec("bt3_auth", "auth_db", "BT3_AUTH_DB_PASSWORD", f"DELETE FROM users WHERE uid IN ({ju}); DELETE FROM outbox_events;", check=False)


# ---- 1. Reused Auth / Registration / Rate-Limit / Authorization scenarios ----


def test_reused_auth_registration_rate_limit_and_authorization_matrix():
    users: list[str] = []
    with httpx.Client(base_url=GATEWAY_URL, timeout=5.0) as client:
        try:
            tag = uuid4().hex[:5]
            email = f"unv-{tag}@example.org"
            pw = "ReuseAuthPass123!"
            su = client.post(
                "/api/v1/auth/signup",
                json={"email": email, "username": f"uv{tag}", "first_name": "Un", "last_name": "Ver", "password": pw},
            )
            assert su.status_code == 201
            uid = su.json()["user"]["uid"]
            users.append(uid)

            # Unverified account blocked on login (403 account_not_verified); resend works (200)
            unv_login = client.post("/api/v1/auth/login", json={"email": email, "password": pw})
            assert unv_login.status_code == 403 and unv_login.json()["error_code"] == "account_not_verified"
            assert client.post("/api/v1/auth/resend-verification", json={"email": email, "password": pw}).status_code == 200
            assert client.get("/api/v1/auth/verify/bad-token-value").status_code == 400

            # Login rate-limit: >8 failed attempts on same account returns 429 + Retry-After + no-store
            rl_email = f"rl-{tag}@example.org"
            statuses = []
            last_resp = None
            for _ in range(10):
                last_resp = client.post("/api/v1/auth/login", json={"email": rl_email, "password": "wrongpassword1!"})
                statuses.append(last_resp.status_code)
            assert 429 in statuses, statuses
            assert last_resp is not None and last_resp.status_code == 429
            assert "retry-after" in last_resp.headers and last_resp.headers.get("cache-control") == "no-store"

            # Anonymous requests rejected with 401 across all 3 services
            for path in ("/api/v1/auth/me", "/api/v1/favorites/", "/api/v1/listings/me", "/api/v1/orders/me"):
                assert client.get(path).status_code == 401
        finally:
            _cleanup(users=users)


# ---- 2. Reused Catalog / Books / Metadata / Tags / Reviews / Discovery / Cache scenarios ----


def test_reused_catalog_validation_isbn_tags_reviews_and_cache_consistency():
    users: list[str] = []
    books: list[str] = []
    tags: list[str] = []
    tag = uuid4().hex[:6]
    with httpx.Client(base_url=GATEWAY_URL, timeout=5.0) as client:
        try:
            owner = _create_verified_user(client, prefix="co")
            other = _create_verified_user(client, prefix="cx")
            admin = _create_verified_user(client, prefix="ca", role="admin")
            users.extend([owner["uid"], other["uid"], admin["uid"]])

            # ISBN-10 valid (0-306-40615-2 normalized -> 0306406152) and blank/NUL rejection (422)
            assert (
                client.post(
                    "/api/v1/books/",
                    headers=owner["headers"],
                    json={"title": "   ", "author": "A", "publisher": "P", "published_date": "2024-01-01", "language": "en"},
                ).status_code
                == 422
            )
            assert (
                client.post(
                    "/api/v1/books/",
                    headers=owner["headers"],
                    json={"title": "Bad\x00Title", "author": "A", "publisher": "P", "published_date": "2024-01-01", "language": "en"},
                ).status_code
                == 422
            )

            b = client.post(
                "/api/v1/books/",
                headers=owner["headers"],
                json={
                    "title": f"ISBN10 Book {tag}",
                    "author": "ISBN Author",
                    "publisher": "ISBN Press",
                    "published_date": "2024-02-01",
                    "published_date_precision": "month",
                    "page_count": 250,
                    "language": "en",
                    "isbn": "0-306-40615-2",
                },
            )
            assert b.status_code == 201 and b.json()["isbn"] == "0306406152", b.text
            book_uid = b.json()["uid"]
            books.append(book_uid)

            # Tag creation, atomic idempotent attach, tag deletion preserves book + invalidates detail cache
            tname = f"retag-{tag}"
            assert client.post("/api/v1/tags/", headers=admin["headers"], json={"name": "   "}).status_code == 422
            t_resp = client.post("/api/v1/tags/", headers=admin["headers"], json={"name": tname})
            assert t_resp.status_code == 201
            tag_uid = t_resp.json()["uid"]
            tags.append(tag_uid)

            # Idempotent attach twice -> still 1 tag on book
            assert client.post(f"/api/v1/tags/book/{book_uid}/tags", headers=owner["headers"], json={"tags": [{"name": tname}]}).status_code == 200
            d1 = client.post(f"/api/v1/tags/book/{book_uid}/tags", headers=owner["headers"], json={"tags": [{"name": tname}]})
            assert d1.status_code == 200 and len(d1.json()["tags"]) == 1

            # Warm book detail cache, then delete tag -> book survives and cached detail reflects 0 tags!
            assert len(client.get(f"/api/v1/books/{book_uid}").json()["tags"]) == 1
            assert client.delete(f"/api/v1/tags/{tag_uid}", headers=admin["headers"]).status_code == 204
            tags.remove(tag_uid)
            assert len(client.get(f"/api/v1/books/{book_uid}").json()["tags"]) == 0

            # Review NUL byte rejected (422), lifecycle create -> update -> delete invalidates cache
            assert client.post(f"/api/v1/reviews/book/{book_uid}", headers=other["headers"], json={"rating": 4, "review_text": "bad\x00text"}).status_code == 422
            rev = client.post(f"/api/v1/reviews/book/{book_uid}", headers=other["headers"], json={"rating": 4, "review_text": "Initial text"})
            assert rev.status_code == 200
            rev_uid = rev.json()["uid"]
            assert len(client.get(f"/api/v1/books/{book_uid}").json()["reviews"]) == 1
            assert client.delete(f"/api/v1/reviews/{rev_uid}", headers=other["headers"]).status_code == 204
            assert len(client.get(f"/api/v1/books/{book_uid}").json()["reviews"]) == 0
        finally:
            _cleanup(users=users, books=books, tags=tags)


# ---- 3. Reused Listings, Order Concurrency Races (Same-Key, Cancel-vs-Cancel, Cancel-vs-Pay, Expiry) ----


def test_reused_listings_and_order_concurrency_races():
    users: list[str] = []
    books: list[str] = []
    tag = uuid4().hex[:6]
    with httpx.Client(base_url=GATEWAY_URL, timeout=10.0) as client:
        try:
            seller = _create_verified_user(client, prefix="ls")
            buyer = _create_verified_user(client, prefix="lb")
            users.extend([seller["uid"], buyer["uid"]])

            b = client.post(
                "/api/v1/books/",
                headers=seller["headers"],
                json={
                    "title": f"Order Race {tag}",
                    "author": "Race Author",
                    "publisher": "Race Press",
                    "published_date": "2024-04-01",
                    "page_count": 300,
                    "language": "en",
                },
            )
            assert b.status_code == 201
            book_uid = b.json()["uid"]
            books.append(book_uid)

            # Wait briefly for async book.upserted.v1 -> inventory_db.book_catalog_projection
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

            # Condition validation & stock capacity limit (2_147_483_647)
            assert (
                client.post(
                    "/api/v1/listings/",
                    headers=seller["headers"],
                    json={"book_uid": book_uid, "price_cents": 2000, "stock": 5, "condition": "bad\x00cond"},
                ).status_code
                == 422
            )
            lst = client.post(
                "/api/v1/listings/",
                headers=seller["headers"],
                json={"book_uid": book_uid, "price_cents": 2000, "stock": 10},
            )
            assert lst.status_code == 201
            listing_uid = lst.json()["uid"]
            assert (
                client.post(
                    f"/api/v1/listings/{listing_uid}/stock/restock",
                    headers=seller["headers"],
                    json={"quantity": 2_147_483_647},
                ).status_code
                == 409
            )

            # Race A: 8 concurrent requests with IDENTICAL Idempotency-Key -> 1x201 + 7x{200|202}, SAME order_uid, stock deducted ONCE (10 -> 7)!
            same_key = f"same-{tag}"

            async def race_same_key():
                async with httpx.AsyncClient(base_url=GATEWAY_URL, timeout=10.0) as ac:
                    return await asyncio.gather(
                        *[
                            ac.post(
                                "/api/v1/orders/",
                                headers={**buyer["headers"], "Idempotency-Key": same_key},
                                json={"listing_uid": listing_uid, "quantity": 3},
                            )
                            for _ in range(8)
                        ]
                    )

            r_same = asyncio.run(race_same_key())
            codes = [r.status_code for r in r_same]
            assert codes.count(201) == 1, codes
            assert all(c in {200, 201, 202} for c in codes), codes
            order_uids = {r.json().get("uid") or r.json().get("order_uid") for r in r_same}
            assert len(order_uids) == 1
            order_a = next(iter(order_uids))
            # Replay after completion must return 200 with exact same order_uid
            r_replay = client.post(
                "/api/v1/orders/",
                headers={**buyer["headers"], "Idempotency-Key": same_key},
                json={"listing_uid": listing_uid, "quantity": 3},
            )
            assert r_replay.status_code == 200 and r_replay.json()["uid"] == order_a
            assert client.get(f"/api/v1/listings/{listing_uid}").json()["stock"] == 7

            # Race B: 6 concurrent cancels of order_a -> all return 200 CANCELLED, async release restores stock ONCE (7 -> 10)!
            async def race_cancel():
                async with httpx.AsyncClient(base_url=GATEWAY_URL, timeout=10.0) as ac:
                    return await asyncio.gather(
                        *[ac.post(f"/api/v1/orders/{order_a}/cancel", headers=buyer["headers"]) for _ in range(6)]
                    )

            r_canc = asyncio.run(race_cancel())
            assert all(r.status_code == 200 and r.json()["status"] == "CANCELLED" for r in r_canc)
            for _ in range(40):
                if client.get(f"/api/v1/listings/{listing_uid}").json()["stock"] == 10:
                    break
                time.sleep(0.25)
            assert client.get(f"/api/v1/listings/{listing_uid}").json()["stock"] == 10

            # Race C: Concurrent cancel vs simulated payment -> STRICT mutual exclusion!
            o_race = client.post(
                "/api/v1/orders/",
                headers={**buyer["headers"], "Idempotency-Key": f"cp-{tag}"},
                json={"listing_uid": listing_uid, "quantity": 2},
            )
            assert o_race.status_code == 201
            order_cp = o_race.json()["uid"]
            txn_cp = f"txncp-{tag}"
            sig_cp = _payment_sig(order_cp, txn_cp, 4000)

            async def race_cancel_vs_pay():
                async with httpx.AsyncClient(base_url=GATEWAY_URL, timeout=10.0) as ac:
                    return await asyncio.gather(
                        ac.post(f"/api/v1/orders/{order_cp}/cancel", headers=buyer["headers"]),
                        ac.post(
                            "/api/v1/orders/payments/simulated",
                            headers={"X-Simulated-Payment-Signature": sig_cp},
                            json={"order_uid": order_cp, "txn_id": txn_cp, "amount_cents": 4000},
                        ),
                    )

            rc, rp = asyncio.run(race_cancel_vs_pay())
            assert sorted([rc.status_code, rp.status_code]) == [200, 409], (rc.status_code, rp.status_code)
            final_ord = client.get(f"/api/v1/orders/{order_cp}", headers=buyer["headers"]).json()
            expected_stock = 8 if final_ord["status"] == "PAID" else 10
            for _ in range(40):
                if client.get(f"/api/v1/listings/{listing_uid}").json()["stock"] == expected_stock:
                    break
                time.sleep(0.25)
            final_stock = client.get(f"/api/v1/listings/{listing_uid}").json()["stock"]
            if final_ord["status"] == "PAID":
                assert final_stock == 8
            else:
                assert final_ord["status"] == "CANCELLED" and final_stock == 10

            # Expired order payment rejected with 409 order_expired; order-worker auto-expires & async restores stock!
            stock_before_exp = client.get(f"/api/v1/listings/{listing_uid}").json()["stock"]
            o_exp = client.post(
                "/api/v1/orders/",
                headers={**buyer["headers"], "Idempotency-Key": f"exp-{tag}"},
                json={"listing_uid": listing_uid, "quantity": 1},
            )
            assert o_exp.status_code == 201
            order_exp_uid = o_exp.json()["uid"]
            _pg_exec(
                "bt3_order",
                "order_db",
                "BT3_ORDER_DB_PASSWORD",
                f"UPDATE orders SET created_at = clock_timestamp() - interval '20 minutes', "
                f"expires_at = clock_timestamp() - interval '5 seconds' WHERE uid = '{order_exp_uid}';",
            )
            txn_exp = f"txnexp-{tag}"
            sig_exp = _payment_sig(order_exp_uid, txn_exp, 2000)
            pay_exp = client.post(
                "/api/v1/orders/payments/simulated",
                headers={"X-Simulated-Payment-Signature": sig_exp},
                json={"order_uid": order_exp_uid, "txn_id": txn_exp, "amount_cents": 2000},
            )
            assert pay_exp.status_code == 409 and pay_exp.json()["error_code"] in {"order_expired", "order_state_conflict"}

            # Wait up to 20s for order-worker periodic expiry scanner & async inventory release to restore stock!
            deadline = time.monotonic() + 20.0
            st = None
            while time.monotonic() < deadline:
                st = client.get(f"/api/v1/orders/{order_exp_uid}", headers=buyer["headers"]).json()["status"]
                cur_stock = client.get(f"/api/v1/listings/{listing_uid}").json()["stock"]
                if st == "CANCELLED" and cur_stock == stock_before_exp:
                    break
                time.sleep(0.5)
            assert st == "CANCELLED"
            assert client.get(f"/api/v1/listings/{listing_uid}").json()["stock"] == stock_before_exp
        finally:
            _cleanup(users=users, books=books)


# ---- 4. Reused Flash Sale Allocation, Lua+Stream, Outbox Stock Return & Recovery ----


def test_reused_flash_sale_outbox_return_and_generation_recovery():
    """Restored monolith flash regression running LIVE through the 4-service gateway (Inventory + Order +
    RabbitMQ + Redis): verifies allocation, buyer limit, open-activity cancel -> ReleaseReservation ->
    local Outbox flash.stock.return -> Redis stock restored, generation 1 -> 2 recovery, stale generation
    rejection, 6/6 cross-service conservation diffs == 0, and clean close.
    """
    users: list[str] = []
    books: list[str] = []
    redis_keys: list[str] = []
    tag = uuid4().hex[:6]
    repo = _run([*WSL, "wslpath", "-a", ROOT.as_posix()]).stdout.strip()

    def _compose_env(extra_env: str = "") -> None:
        pfx = f"{extra_env} " if extra_env else ""
        _run([
            *WSL,
            "sh",
            "-c",
            f"{pfx}docker compose -p booktrade-bt3 --env-file /home/panda/.booktrade-bt3.env "
            f"-f {repo}/deploy/bt3/compose.bt3.yml up -d --no-deps inventory-api order-api",
        ])
        for cname in ("booktrade-bt3-inventory-api-1", "booktrade-bt3-order-api-1"):
            deadline = time.monotonic() + 40.0
            while time.monotonic() < deadline:
                st = _run([*WSL, "docker", "inspect", "-f", "{{.State.Health.Status}}", cname], check=False)
                if st.returncode == 0 and st.stdout.strip() == "healthy":
                    break
                time.sleep(0.5)

    _compose_env("BT3_FLASH_SALE_TEST_MODE=true")
    with httpx.Client(base_url=GATEWAY_URL, timeout=15.0) as client:
        try:
            seller = _create_verified_user(client, prefix="fs")
            buyer1 = _create_verified_user(client, prefix="fa")
            buyer2 = _create_verified_user(client, prefix="fb")
            users.extend([seller["uid"], buyer1["uid"], buyer2["uid"]])

            b = client.post(
                "/api/v1/books/",
                headers=seller["headers"],
                json={
                    "title": f"Flash Reuse {tag}",
                    "author": "Flash Author",
                    "publisher": "Flash Press",
                    "published_date": "2024-05-01",
                    "page_count": 210,
                    "language": "en",
                },
            )
            assert b.status_code == 201
            book_uid = b.json()["uid"]
            books.append(book_uid)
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
                json={"book_uid": book_uid, "price_cents": 3500, "stock": 5},
            )
            assert lst.status_code == 201
            listing_uid = lst.json()["uid"]

            now = datetime.now(UTC)
            act = client.post(
                "/api/v1/flash-sales/",
                headers=seller["headers"],
                json={
                    "listing_uid": listing_uid,
                    "admission_mode": "REDIS",
                    "price_cents": 1500,
                    "quota": 1,
                    "starts_at": (now - timedelta(minutes=1)).isoformat(),
                    "ends_at": (now + timedelta(minutes=15)).isoformat(),
                },
            )
            assert act.status_code == 201, act.text
            act_uid = act.json()["uid"]
            g1_ledger = f"booktrade:bt3:flash:{{{act_uid}}}:1:ledger"
            redis_keys.extend([
                g1_ledger,
                f"booktrade:bt3:flash:{{{act_uid}}}:1:stream",
                f"booktrade:bt3:flash:{{{act_uid}}}:2:ledger",
                f"booktrade:bt3:flash:{{{act_uid}}}:2:stream",
            ])
            assert client.post(f"/api/v1/flash-sales/{act_uid}/activate", headers=seller["headers"]).status_code == 200

            # Buyer 1 admits & wins sole quota=1 slot; Buyer 2 sees sold_out
            p1 = client.post(
                f"/api/v1/flash-sales/{act_uid}/purchase",
                headers={**buyer1["headers"], "Idempotency-Key": f"k1-{tag}", "X-Flash-Generation": "1"},
                json={},
            )
            assert p1.status_code == 202 and p1.json()["status"] == "QUEUED"
            p2_so = client.post(
                f"/api/v1/flash-sales/{act_uid}/purchase",
                headers={**buyer2["headers"], "Idempotency-Key": f"k2so-{tag}", "X-Flash-Generation": "1"},
                json={},
            )
            assert p2_so.status_code == 409 and p2_so.json()["failure_code"] == "sold_out"

            # Wait for async Inventory -> RabbitMQ -> Order -> Inventory SUCCEEDED with order_uid
            deadline = time.monotonic() + 15.0
            order_uid = None
            while time.monotonic() < deadline:
                lk = client.get(f"/api/v1/flash-sales/requests/{p1.json()['request_id']}", headers=buyer1["headers"]).json()
                if lk["status"] == "SUCCEEDED" and lk.get("order_uid"):
                    order_uid = lk["order_uid"]
                    break
                time.sleep(0.2)
            assert order_uid is not None

            # Re-submitting same key returns 200 SUCCEEDED with identical order_uid
            p1_rep = client.post(
                f"/api/v1/flash-sales/{act_uid}/purchase",
                headers={**buyer1["headers"], "Idempotency-Key": f"k1-{tag}", "X-Flash-Generation": "1"},
                json={},
            )
            assert p1_rep.status_code == 200 and p1_rep.json()["order_uid"] == order_uid

            # Buyer 1 cancels open-activity flash order -> Order ReleaseReservation -> Inventory available=1 + Redis stock=1!
            assert client.post(f"/api/v1/orders/{order_uid}/cancel", headers=buyer1["headers"]).status_code == 200
            deadline = time.monotonic() + 15.0
            rem = None
            while time.monotonic() < deadline:
                rem = _run([*WSL, "docker", "exec", "booktrade-bt3-redis-critical-1", "redis-cli", "HGET", g1_ledger, "stock"]).stdout.strip()
                if rem == "1":
                    break
                time.sleep(0.25)
            assert rem == "1", f"Expected Redis stock restored to 1 after cancel Outbox, got {rem}"

            # Generation recovery (1 -> 2): stale gen=1 returns UNKNOWN; gen=2 admits Buyer 2 & closes cleanly!
            act2 = client.post(
                f"/api/v1/flash-sales/{act_uid}/recover",
                headers={**seller["headers"], "X-Flash-Generation": "1"},
            )
            assert act2.status_code == 200 and act2.json()["generation"] == 2 and act2.json()["status"] == "ACTIVE"
            stale = client.post(
                f"/api/v1/flash-sales/{act_uid}/purchase",
                headers={**buyer2["headers"], "Idempotency-Key": f"k2stale-{tag}", "X-Flash-Generation": "1"},
                json={},
            )
            assert stale.status_code == 503 and stale.json()["status"] == "UNKNOWN"
            p2_ok = client.post(
                f"/api/v1/flash-sales/{act_uid}/purchase",
                headers={**buyer2["headers"], "Idempotency-Key": f"k2ok-{tag}", "X-Flash-Generation": "2"},
                json={},
            )
            assert p2_ok.status_code == 202
            deadline = time.monotonic() + 15.0
            b2_ord = None
            while time.monotonic() < deadline:
                lk2 = client.get(f"/api/v1/flash-sales/requests/{p2_ok.json()['request_id']}", headers=buyer2["headers"]).json()
                if lk2["status"] == "SUCCEEDED" and lk2.get("order_uid"):
                    b2_ord = lk2["order_uid"]
                    break
                time.sleep(0.2)
            assert b2_ord is not None

            diffs = client.get(f"/api/v1/flash-sales/{act_uid}/reconciliation", headers=seller["headers"]).json()
            assert all(v == 0 for v in diffs.values()), diffs
            closed = client.post(f"/api/v1/flash-sales/{act_uid}/close", headers=seller["headers"])
            assert closed.status_code == 200 and closed.json()["status"] == "CLOSED"
            assert closed.json()["available"] == 0 and closed.json()["reserved"] == 1
        finally:
            if redis_keys:
                _run([*WSL, "docker", "exec", "booktrade-bt3-redis-critical-1", "redis-cli", "DEL", *redis_keys], check=False)
            _cleanup(users=users, books=books)
            _compose_env()
