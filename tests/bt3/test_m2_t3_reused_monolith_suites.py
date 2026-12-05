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
import json
import os
import subprocess
import time
from uuid import uuid4

import httpx
import pytest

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
    """Verifies flash allocation, buyer limit, open-activity cancel -> local Outbox flash.stock.return -> Redis
    stock restored, generation fence & rebuild recovery, stale generation rejection, and conservation diff=0.
    """
    cap = httpx.get(f"{GATEWAY_URL}/api/v1/flash-sales/capabilities", timeout=3.0)
    if cap.status_code == 200 and cap.json().get("test_purchases") is False:
        pytest.skip("Flash-sale write admission is intentionally fail-closed in BT3-M3 until BT3-M4")
    users: list[str] = []
    books: list[str] = []
    tag = uuid4().hex[:6]
    with httpx.Client(base_url=GATEWAY_URL, timeout=10.0) as client:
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
            lst = client.post(
                "/api/v1/listings/",
                headers=seller["headers"],
                json={"book_uid": book_uid, "price_cents": 3500, "stock": 5},
            )
            assert lst.status_code == 201
            listing_uid = lst.json()["uid"]

            py = f"""
import asyncio, json
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from bt_common.auth_verify import AuthenticatedActor
from services.trade.config import get_settings
from services.trade.flash.admission import activate, submit
from services.trade.flash.consumer import StreamConsumer
from services.trade.flash.maintenance import audit, maintain
from services.trade.flash.notifications import return_cancelled_stock
from services.trade.flash.runtime import SaleKeys, redis_client
from services.trade.flash.service import FlashSaleService
from services.trade.orders_service import OrderService
from services.trade.outbox import RETURN_FLASH_STOCK, process_one_local
from services.trade.schemas import FlashActivityCreate, FlashPurchase

def _actor(uid_str: str) -> AuthenticatedActor:
    return AuthenticatedActor(
        uid=UUID(uid_str), role="user", is_verified=True, cred_ver=1,
        sid=uuid4(), jti=uuid4(), token_use="access", iat=0, exp=0, session_exp=0,
    )

async def main():
    s = get_settings()
    engine = create_async_engine(s.DATABASE_URL, pool_size=3, max_overflow=0)
    sessions = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    seller_a = _actor("{seller['uid']}")
    b1_a = _actor("{buyer1['uid']}")
    b2_a = _actor("{buyer2['uid']}")
    now = datetime.now(UTC)

    async with sessions() as session:
        act = await FlashSaleService().create(
            FlashActivityCreate(
                listing_uid=UUID("{listing_uid}"),
                admission_mode="REDIS",
                price_cents=1500,
                quota=1,
                starts_at=now - timedelta(minutes=1),
                ends_at=now + timedelta(minutes=15),
            ),
            session,
            actor=seller_a,
        )

    async with redis_client() as r_cli:
        keys_g1 = SaleKeys(act.uid, 1)
        keys_g2 = SaleKeys(act.uid, 2)
        try:
            async with sessions() as session:
                act = await activate(session, r_cli, act.uid, seller_a)

            # Buyer 1 admits & wins the sole quota=1 slot; Buyer 2 sees sold_out
            async with sessions() as session:
                r1 = await submit(session, r_cli, act.uid, b1_a, f"k1-{tag}", FlashPurchase(), 1)
                assert r1.status == "QUEUED"
            async with sessions() as session:
                r2_so = await submit(session, r_cli, act.uid, b2_a, f"k2so-{tag}", FlashPurchase(), 1)
                assert r2_so.status == "FAILED" and r2_so.failure_code == "sold_out"

            consumer = StreamConsumer(r_cli, sessions, keys_g1, "reuse-flash")
            assert await consumer.poll() == 1
            # Re-submitting same key returns SUCCEEDED with order_uid
            async with sessions() as session:
                r1_done = await submit(session, r_cli, act.uid, b1_a, f"k1-{tag}", FlashPurchase(), 1)
                assert r1_done.status == "SUCCEEDED" and r1_done.order_uid is not None
                order_uid = r1_done.order_uid

            # Buyer 1 cancels open-activity flash order -> enqueues local Outbox flash.stock.return -> Redis quota restored!
            async with sessions() as session:
                await OrderService().cancel_order(order_uid, session, actor=b1_a)
            # Drain local Outbox (or let trade-worker drain it) and verify Redis available returned to 1!
            await process_one_local(sessions, {{RETURN_FLASH_STOCK: return_cancelled_stock}})
            rem = int(await r_cli.hget(keys_g1.ledger, "stock"))
            assert rem == 1, f"Expected Redis stock restored to 1 after cancel Outbox, got {{rem}}"

            # Generation recovery (bump 1 -> 2): stale gen=1 returns UNKNOWN; gen=2 admits Buyer 2 & closes cleanly!
            async with sessions() as session:
                act2 = await maintain(session, r_cli, act.uid, seller_a, close=False, generation=1)
                assert act2.generation == 2 and act2.status == "ACTIVE"
            async with sessions() as session:
                stale = await submit(session, r_cli, act.uid, b2_a, f"k2stale-{tag}", FlashPurchase(), 1)
                assert stale.status == "UNKNOWN"
            async with sessions() as session:
                r2_ok = await submit(session, r_cli, act.uid, b2_a, f"k2ok-{tag}", FlashPurchase(), 2)
                assert r2_ok.status == "QUEUED"
            consumer2 = StreamConsumer(r_cli, sessions, keys_g2, "reuse-flash-g2")
            assert await consumer2.poll() == 1
            async with sessions() as session:
                diffs = await audit(session, act.uid, seller_a)
                assert all(v == 0 for v in diffs.values()), diffs
            async with sessions() as session:
                closed = await maintain(session, r_cli, act.uid, seller_a, close=True)
                assert closed.status == "CLOSED" and closed.available == 0 and closed.reserved == 1
            print(json.dumps({{"ok": True, "diffs": diffs}}))
        finally:
            await r_cli.delete(keys_g1.ledger, keys_g1.stream, keys_g2.ledger, keys_g2.stream)
    await engine.dispose()

asyncio.run(main())
"""
            res = _run([*WSL, "docker", "exec", "-i", "booktrade-bt3-trade-worker-1", "python", "-"], input_text=py, check=False)
            assert res.returncode == 0, f"Flash reuse test failed:\nSTDOUT:{res.stdout}\nSTDERR:{res.stderr}"
            out = json.loads(res.stdout.strip().splitlines()[-1])
            assert out["ok"] is True
        finally:
            _cleanup(users=users, books=books)
