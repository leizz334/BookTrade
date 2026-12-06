"""Live Compose integration tests for BT3-M1-T3 (Catalog service, cache/ranking/UV, deletion barrier & recovery)."""

from __future__ import annotations

import asyncio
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


def _catalog_service_live() -> bool:
    try:
        r = httpx.get(f"{GATEWAY_URL}/api/v1/books/", timeout=1.5)
        return r.status_code == 200 and r.headers.get("x-service-name") == "catalog"
    except Exception:
        return False


pytestmark = pytest.mark.skipif(
    not _catalog_service_live(),
    reason="booktrade-bt3 catalog-api is not active behind 127.0.0.1:18180",
)


def _run(cmd: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, encoding="utf-8", errors="replace", capture_output=True, check=check)


def _pg_exec(role: str, db: str, pw_var: str, sql: str, *, check: bool = True) -> subprocess.CompletedProcess[str]:
    script = (
        f'. /home/panda/.booktrade-bt3.env && '
        f'docker exec -i -e PGPASSWORD="${pw_var}" booktrade-bt3-postgres-1 '
        f'psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -U {role} -d {db} -t -A'
    )
    return subprocess.run(
        [*WSL, "sh", "-c", script],
        input=sql,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
        check=check,
    )


def _compose(*args: str) -> None:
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
            *args,
        ]
    )


def _signup_and_login(client: httpx.Client, *, prefix: str, role: str = "user") -> dict:
    tag = uuid4().hex[:5]
    email = f"{prefix}-{tag}@example.org"
    username = f"{prefix[:2]}{tag}"
    password = "SyntheticCatPass123!"
    su = client.post(
        "/api/v1/auth/signup",
        json={"email": email, "username": username, "first_name": "Cat", "last_name": "User", "password": password},
    )
    assert su.status_code == 201, su.text
    uid = su.json()["user"]["uid"]
    _pg_exec(
        "bt3_auth",
        "auth_db",
        "BT3_AUTH_DB_PASSWORD",
        f"UPDATE users SET is_verified = true, role = '{role}' WHERE uid = '{uid}';",
    )
    tok = client.post("/api/v1/auth/login", json={"email": email, "password": password}).json()["access_token"]
    return {"uid": uid, "email": email, "username": username, "token": tok, "headers": {"Authorization": f"Bearer {tok}"}}


def _cleanup_all(*, user_uids: list[str], book_uids: list[str], tag_uids: list[str] = ()):
    if book_uids:
        joined = ", ".join(f"'{b}'" for b in book_uids)
        _pg_exec(
            "bt3_order",
            "order_db",
            "BT3_ORDER_DB_PASSWORD",
            f"DELETE FROM saga_operations WHERE order_uid IN (SELECT order_uid FROM order_items WHERE book_uid IN ({joined}));"
            f"DELETE FROM orders WHERE uid IN (SELECT order_uid FROM order_items WHERE book_uid IN ({joined}));",
            check=False,
        )
        _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"DELETE FROM inventory_reservations WHERE book_uid IN ({joined});"
            f"DELETE FROM listings WHERE book_uid IN ({joined});"
            f"DELETE FROM book_catalog_projection WHERE book_uid IN ({joined});",
            check=False,
        )
        _pg_exec(
            "bt3_catalog",
            "catalog_db",
            "BT3_CATALOG_DB_PASSWORD",
            f"DELETE FROM books WHERE uid IN ({joined}); DELETE FROM outbox_events;",
            check=False,
        )
    if tag_uids:
        joined_t = ", ".join(f"'{t}'" for t in tag_uids)
        _pg_exec("bt3_catalog", "catalog_db", "BT3_CATALOG_DB_PASSWORD", f"DELETE FROM tags WHERE uid IN ({joined_t});", check=False)
    if user_uids:
        joined_u = ", ".join(f"'{u}'" for u in user_uids)
        _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"DELETE FROM seller_projection WHERE user_uid IN ({joined_u});",
            check=False,
        )
        _pg_exec(
            "bt3_auth",
            "auth_db",
            "BT3_AUTH_DB_PASSWORD",
            f"DELETE FROM outbox_events; DELETE FROM users WHERE uid IN ({joined_u});",
            check=False,
        )


def test_catalog_secret_isolation_and_worker_alive():
    for container in ("booktrade-bt3-catalog-api-1", "booktrade-bt3-catalog-worker-1"):
        priv = _run(
            [*WSL, "docker", "exec", container, "test", "-e", "/run/secrets/auth_ed25519_private.pem"],
            check=False,
        )
        assert priv.returncode != 0, f"{container} must NOT have Auth private key"
        jwt_sec = _run([*WSL, "docker", "exec", container, "sh", "-c", 'printf "%s" "${JWT_SECRET:-}"']).stdout
        assert jwt_sec == "", f"{container} must NOT receive Auth JWT_SECRET"

    metrics = _run(
        [
            *WSL,
            "docker",
            "exec",
            "booktrade-bt3-catalog-worker-1",
            "python",
            "-c",
            "from urllib.request import urlopen; print(urlopen('http://127.0.0.1:9103/metrics', timeout=2).read().decode())",
        ]
    ).stdout
    assert "bt3_catalog_worker_alive 1.0" in metrics


def test_catalog_domain_cache_ranking_uv_and_cross_service_order_flow():
    users: list[str] = []
    books: list[str] = []
    tags: list[str] = []
    with httpx.Client(base_url=GATEWAY_URL, timeout=5.0) as client:
        try:
            seller = _signup_and_login(client, prefix="cs")
            buyer = _signup_and_login(client, prefix="cb")
            admin = _signup_and_login(client, prefix="ca", role="admin")
            users.extend([seller["uid"], buyer["uid"], admin["uid"]])

            tag_name = f"bt3-tag-{uuid4().hex[:6]}"
            # Admin live-verified tag creation; non-admin gets 403
            assert client.post("/api/v1/tags/", headers=seller["headers"], json={"name": tag_name}).status_code == 403
            t_resp = client.post("/api/v1/tags/", headers=admin["headers"], json={"name": tag_name})
            assert t_resp.status_code == 201 and t_resp.headers.get("x-service-name") == "catalog"
            tags.append(t_resp.json()["uid"])

            # Create book with null page_count, year precision, valid ISBN-13
            # Valid ISBN-13: 9780306406157 (or dynamic valid check digit)
            prefix12 = f"978{str(int(uuid4().hex[:9], 16) % 10**9).zfill(9)}"
            check = (10 - sum(int(c) * (1 if i % 2 == 0 else 3) for i, c in enumerate(prefix12)) % 10) % 10
            isbn13 = f"{prefix12}{check}"
            title = f"Distributed Systems {uuid4().hex[:6]}"
            b_resp = client.post(
                "/api/v1/books/",
                headers=seller["headers"],
                json={
                    "title": title,
                    "author": "Martin Author",
                    "publisher": "Tech Press",
                    "published_date": "2024-01-01",
                    "published_date_precision": "year",
                    "page_count": None,
                    "language": "en",
                    "isbn": isbn13,
                },
            )
            assert b_resp.status_code == 201 and b_resp.headers.get("x-service-name") == "catalog", b_resp.text
            book = b_resp.json()
            book_uid = book["uid"]
            books.append(book_uid)
            assert book["page_count"] is None and book["published_date_precision"] == "year"

            # Duplicate ISBN -> 409 book_exists
            dup = client.post(
                "/api/v1/books/",
                headers=seller["headers"],
                json={
                    "title": "Dup",
                    "author": "A",
                    "publisher": "P",
                    "published_date": "2024-01-01",
                    "language": "en",
                    "isbn": isbn13,
                },
            )
            assert dup.status_code == 409 and dup.json()["error_code"] == "book_exists"

            # Zero dual-write into compat_db.books
            compat_books = _pg_exec(
                "bt3_compat", "compat_db", "BT3_COMPAT_DB_PASSWORD", f"SELECT count(*) FROM books WHERE uid = '{book_uid}';"
            ).stdout.strip()
            assert compat_books == "0"

            # Link tag, add review, favorite, search by tag/q
            link = client.post(f"/api/v1/tags/book/{book_uid}/tags", headers=seller["headers"], json={"tags": [{"name": tag_name}]})
            assert link.status_code == 200 and len(link.json()["tags"]) == 1
            rev = client.post(
                f"/api/v1/reviews/book/{book_uid}",
                headers=buyer["headers"],
                json={"rating": 5, "review_text": "Essential microservices reference"},
            )
            assert rev.status_code == 200 and rev.headers.get("x-service-name") == "catalog"
            assert client.put(f"/api/v1/favorites/{book_uid}", headers=buyer["headers"]).status_code == 204
            fav_page = client.get("/api/v1/favorites/", headers=buyer["headers"])
            assert fav_page.status_code == 200 and [i["book"]["uid"] for i in fav_page.json()["items"]] == [book_uid]
            search = client.get("/api/v1/books/", params={"tag": tag_name, "q": isbn13})
            assert search.status_code == 200 and [b["uid"] for b in search.json()["items"]] == [book_uid]

            # Wait briefly for async outbox invalidation (delayed double-delete) from create/tag/review to drain,
            # then verify GET /books/{uid} populates redis-cache and ZSet ranking.
            inv_deadline = time.monotonic() + 5.0
            while time.monotonic() < inv_deadline:
                pending_inv = _pg_exec(
                    "bt3_catalog",
                    "catalog_db",
                    "BT3_CATALOG_DB_PASSWORD",
                    f"SELECT count(*) FROM outbox_events WHERE channel='LOCAL_CELERY' AND status IN ('PENDING','DELIVERED') "
                    f"AND payload::text LIKE '%{book_uid}%';",
                ).stdout.strip()
                if pending_inv == "0":
                    break
                time.sleep(0.2)
            detail = client.get(f"/api/v1/books/{book_uid}")
            assert detail.status_code == 200 and len(detail.json()["reviews"]) == 1
            cache_exists = _run(
                [*WSL, "docker", "exec", "booktrade-bt3-redis-cache-1", "redis-cli", "EXISTS", f"booktrade:bt3:cache:book-detail:v1:{book_uid}"]
            ).stdout.strip()
            assert cache_exists == "1"

            pop = client.get("/api/v1/books/popular", params={"window": "day", "limit": 50})
            assert pop.status_code == 200 and pop.json()["available"] is True
            assert any(item["book"]["uid"] == book_uid for item in pop.json()["items"])

            # /analytics/uv routes to Catalog, requires admin, default disabled -> available=false
            assert client.get("/api/v1/analytics/uv", headers=seller["headers"]).status_code == 403
            uv = client.get("/api/v1/analytics/uv", headers=admin["headers"])
            assert uv.status_code == 200 and uv.headers.get("x-service-name") == "catalog" and uv.json()["available"] is False

            # /auth/me aggregates books & reviews from Catalog service with ZERO Auth code changes!
            me_seller = client.get("/api/v1/auth/me", headers=seller["headers"])
            assert me_seller.status_code == 200 and [b["uid"] for b in me_seller.json()["books"]] == [book_uid]
            me_buyer = client.get("/api/v1/auth/me", headers=buyer["headers"])
            assert me_buyer.status_code == 200 and len(me_buyer.json()["reviews"]) == 1

            # Cross-service Trade flow: create listing (pulls book & seller projections) -> search -> order -> cancel
            lst = client.post(
                "/api/v1/listings/",
                headers=seller["headers"],
                json={"book_uid": book_uid, "price_cents": 3200, "stock": 4},
            )
            assert lst.status_code == 201 and lst.headers.get("x-service-name") == "inventory", lst.text
            listing_uid = lst.json()["uid"]
            found = client.get("/api/v1/listings/", params={"q": title, "in_stock": True})
            assert found.status_code == 200 and [i["uid"] for i in found.json()["items"]] == [listing_uid]
            assert found.json()["items"][0]["seller_username"] == seller["username"]

            ord_r = client.post(
                "/api/v1/orders/",
                headers={**buyer["headers"], "Idempotency-Key": f"cat-ord-{uuid4().hex[:8]}"},
                json={"listing_uid": listing_uid, "quantity": 1},
            )
            assert ord_r.status_code == 201 and ord_r.json()["item"]["book_title"] == title, ord_r.text
            assert client.post(f"/api/v1/orders/{ord_r.json()['uid']}/cancel", headers=buyer["headers"]).status_code == 200

            # Catalog cache invalidation Outbox (LOCAL_CELERY -> COMPLETED) and RabbitMQ Outbox (RABBITMQ -> PUBLISHED)
            patched = client.patch(f"/api/v1/books/{book_uid}", headers=seller["headers"], json={"publisher": "Updated Press"})
            assert patched.status_code == 200
            time.sleep(1.5)
            pending_outbox = _pg_exec(
                "bt3_catalog",
                "catalog_db",
                "BT3_CATALOG_DB_PASSWORD",
                "SELECT count(*) FROM outbox_events WHERE "
                "(channel = 'LOCAL_CELERY' AND status <> 'COMPLETED') OR "
                "(channel = 'RABBITMQ' AND status <> 'PUBLISHED');",
            ).stdout.strip()
            assert pending_outbox == "0"
        finally:
            _cleanup_all(user_uids=users, book_uids=books, tag_uids=tags)


def test_catalog_cache_offline_degradation_and_origin_timeout():
    users: list[str] = []
    books: list[str] = []
    with httpx.Client(base_url=GATEWAY_URL, timeout=5.0) as client:
        try:
            owner = _signup_and_login(client, prefix="cr")
            users.append(owner["uid"])
            b = client.post(
                "/api/v1/books/",
                headers=owner["headers"],
                json={
                    "title": f"Resilience Book {uuid4().hex[:5]}",
                    "author": "A",
                    "publisher": "P",
                    "published_date": "2024-02-01",
                    "language": "en",
                },
            )
            assert b.status_code == 201
            book_uid = b.json()["uid"]
            books.append(book_uid)

            # Stop disposable redis-cache -> catalog stays ready=200, detail reads origin 200, popular degrades available=false!
            _compose("stop", "redis-cache")
            try:
                ready = _run(
                    [
                        *WSL,
                        "docker",
                        "exec",
                        "booktrade-bt3-catalog-api-1",
                        "python",
                        "-c",
                        "from urllib.request import urlopen; print(urlopen('http://127.0.0.1:8000/internal/health/ready', timeout=2).status)",
                    ]
                ).stdout.strip()
                assert ready == "200"
                assert client.get(f"/api/v1/books/{book_uid}").status_code == 200
                pop_deg = client.get("/api/v1/books/popular")
                assert pop_deg.status_code == 200 and pop_deg.json()["available"] is False and pop_deg.json()["items"] == []
            finally:
                _compose("up", "-d", "--wait", "redis-cache")

            # After redis-cache returns, popular recovers to available=true
            for _ in range(10):
                r = client.get("/api/v1/books/popular")
                if r.status_code == 200 and r.json()["available"] is True:
                    break
                time.sleep(0.3)
            assert client.get("/api/v1/books/popular").json()["available"] is True
        finally:
            _cleanup_all(user_uids=users, book_uids=books)


def test_book_deletion_barrier_restrict_concurrency_and_crash_recovery():
    users: list[str] = []
    books: list[str] = []
    with httpx.Client(base_url=GATEWAY_URL, timeout=6.0) as client:
        try:
            owner = _signup_and_login(client, prefix="do")
            seller2 = _signup_and_login(client, prefix="ds")
            users.extend([owner["uid"], seller2["uid"]])

            def _make_book(label: str) -> str:
                r = client.post(
                    "/api/v1/books/",
                    headers=owner["headers"],
                    json={
                        "title": f"Barrier {label} {uuid4().hex[:5]}",
                        "author": "Author",
                        "publisher": "Pub",
                        "published_date": "2024-03-01",
                        "language": "en",
                    },
                )
                assert r.status_code == 201, r.text
                uid = r.json()["uid"]
                books.append(uid)
                return uid

            # 1. ACTIVE and INACTIVE listings BOTH block book deletion with 409 book_has_listings
            b_listed = _make_book("listed")
            lst = client.post(
                "/api/v1/listings/",
                headers=owner["headers"],
                json={"book_uid": b_listed, "price_cents": 1500, "stock": 2},
            )
            assert lst.status_code == 201
            listing_uid = lst.json()["uid"]

            d_active = client.delete(f"/api/v1/books/{b_listed}", headers=owner["headers"])
            assert d_active.status_code == 409 and d_active.json()["error_code"] == "book_has_listings"
            assert client.get(f"/api/v1/books/{b_listed}").status_code == 200

            assert client.post(f"/api/v1/listings/{listing_uid}/deactivate", headers=owner["headers"]).status_code == 200
            d_inactive = client.delete(f"/api/v1/books/{b_listed}", headers=owner["headers"])
            assert d_inactive.status_code == 409 and d_inactive.json()["error_code"] == "book_has_listings"
            # Verify book reverted cleanly to ACTIVE in catalog_db
            status_after = _pg_exec(
                "bt3_catalog", "catalog_db", "BT3_CATALOG_DB_PASSWORD", f"SELECT lifecycle_status FROM books WHERE uid = '{b_listed}';"
            ).stdout.strip()
            assert status_after == "ACTIVE"

            # 2. High-concurrency race: 10 rounds of simultaneous DELETE book + 2 concurrent POST listings!
            async def race_round(book_uid: str):
                async with httpx.AsyncClient(base_url=GATEWAY_URL, timeout=6.0) as ac:
                    return await asyncio.gather(
                        ac.delete(f"/api/v1/books/{book_uid}", headers=owner["headers"]),
                        ac.post(
                            "/api/v1/listings/",
                            headers=owner["headers"],
                            json={"book_uid": book_uid, "price_cents": 1200, "stock": 1},
                        ),
                        ac.post(
                            "/api/v1/listings/",
                            headers=seller2["headers"],
                            json={"book_uid": book_uid, "price_cents": 1300, "stock": 1},
                        ),
                    )

            for i in range(10):
                race_book = _make_book(f"race-{i}")
                del_r, l1_r, l2_r = asyncio.run(race_round(race_book))
                cat_rows = int(
                    _pg_exec(
                        "bt3_catalog", "catalog_db", "BT3_CATALOG_DB_PASSWORD", f"SELECT count(*) FROM books WHERE uid = '{race_book}';"
                    ).stdout.strip()
                )
                list_rows = int(
                    _pg_exec(
                        "bt3_inventory", "inventory_db", "BT3_INVENTORY_DB_PASSWORD", f"SELECT count(*) FROM listings WHERE book_uid = '{race_book}';"
                    ).stdout.strip()
                )
                barrier = _pg_exec(
                    "bt3_inventory",
                    "inventory_db",
                    "BT3_INVENTORY_DB_PASSWORD",
                    f"SELECT deletion_barrier FROM book_catalog_projection WHERE book_uid = '{race_book}';",
                ).stdout.strip()

                if del_r.status_code == 204:
                    # Book deleted -> MUST have 0 orphan listings and deletion_barrier=t!
                    assert cat_rows == 0, f"Round {i}: book still present after 204"
                    assert list_rows == 0, f"Round {i}: ORPHAN LISTING CREATED ({l1_r.status_code}, {l2_r.status_code})"
                    assert barrier == "t", f"Round {i}: deletion_barrier not set"
                    assert l1_r.status_code == 404 and l2_r.status_code == 404
                    # Post-delete listing attempt MUST also be blocked by barrier!
                    late = client.post(
                        "/api/v1/listings/",
                        headers=owner["headers"],
                        json={"book_uid": race_book, "price_cents": 1100, "stock": 1},
                    )
                    assert late.status_code == 404
                else:
                    # Listing won first -> DELETE MUST return 409, book MUST stay ACTIVE, >=1 listing exists!
                    assert del_r.status_code == 409 and del_r.json()["error_code"] == "book_has_listings", (i, del_r.status_code, del_r.text)
                    assert cat_rows == 1 and list_rows >= 1 and barrier == "f"

            # 3. Crash recovery Branch A: stuck DELETING book with NO listings -> auto-converges to physically deleted!
            b_crash_del = _make_book("crash-del")
            _pg_exec(
                "bt3_catalog",
                "catalog_db",
                "BT3_CATALOG_DB_PASSWORD",
                f"UPDATE books SET lifecycle_status='DELETING', catalog_version=catalog_version+1, "
                f"deleting_since=clock_timestamp() - interval '30 seconds' WHERE uid='{b_crash_del}';",
            )
            # While DELETING, PATCH must be rejected with 409 book_deleting (if hit before worker deletes)
            converged_del = False
            for _ in range(20):
                cnt = _pg_exec(
                    "bt3_catalog", "catalog_db", "BT3_CATALOG_DB_PASSWORD", f"SELECT count(*) FROM books WHERE uid='{b_crash_del}';"
                ).stdout.strip()
                if cnt == "0":
                    converged_del = True
                    break
                time.sleep(0.4)
            assert converged_del, "catalog-worker failed to converge stuck DELETING book with no listings"
            b_flag = _pg_exec(
                "bt3_inventory",
                "inventory_db",
                "BT3_INVENTORY_DB_PASSWORD",
                f"SELECT deletion_barrier FROM book_catalog_projection WHERE book_uid='{b_crash_del}';",
            ).stdout.strip()
            assert b_flag == "t"

            # 4. Crash recovery Branch B: stuck DELETING book WITH existing listing -> auto-reverts to ACTIVE!
            _pg_exec(
                "bt3_catalog",
                "catalog_db",
                "BT3_CATALOG_DB_PASSWORD",
                f"UPDATE books SET lifecycle_status='DELETING', catalog_version=catalog_version+1, "
                f"deleting_since=clock_timestamp() - interval '30 seconds' WHERE uid='{b_listed}';",
            )
            converged_rev = False
            for _ in range(20):
                st = _pg_exec(
                    "bt3_catalog", "catalog_db", "BT3_CATALOG_DB_PASSWORD", f"SELECT lifecycle_status FROM books WHERE uid='{b_listed}';"
                ).stdout.strip()
                if st == "ACTIVE":
                    converged_rev = True
                    break
                time.sleep(0.4)
            assert converged_rev, "catalog-worker failed to revert stuck DELETING book that has listings"
            assert client.get(f"/api/v1/books/{b_listed}").status_code == 200

            # 5. Outage during delete: stop inventory-api -> DELETE returns 503 & persists DELETING; restart -> converges!
            b_outage = _make_book("outage")
            _compose("stop", "inventory-api")
            try:
                d_out = client.delete(f"/api/v1/books/{b_outage}", headers=owner["headers"])
                assert d_out.status_code == 503 and d_out.json()["error_code"] == "catalog_barrier_unavailable"
                # While DELETING, PATCH returns 409 book_deleting
                p_del = client.patch(f"/api/v1/books/{b_outage}", headers=owner["headers"], json={"title": "Blocked"})
                assert p_del.status_code == 409 and p_del.json()["error_code"] == "book_deleting"
            finally:
                _compose("up", "-d", "--wait", "inventory-api")

            outage_converged = False
            for _ in range(25):
                cnt = _pg_exec(
                    "bt3_catalog", "catalog_db", "BT3_CATALOG_DB_PASSWORD", f"SELECT count(*) FROM books WHERE uid='{b_outage}';"
                ).stdout.strip()
                if cnt == "0":
                    outage_converged = True
                    break
                time.sleep(0.5)
            assert outage_converged, "Stuck DELETING book after inventory-api outage did not converge upon recovery"
        finally:
            _cleanup_all(user_uids=users, book_uids=books)
