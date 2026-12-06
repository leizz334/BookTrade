"""BT3-M6 comprehensive 4-service ASGI + Worker + Outbox/Inbox + Saga + Flash contract suite.

Executes all four microservices (`services.auth`, `services.catalog`, `services.inventory`,
`services.order`) and `libs.bt_common` in-process via `httpx.ASGITransport` and governed
`InternalHTTPClient` transports against REAL PostgreSQL (`auth_db`, `catalog_db`, `inventory_db`,
`order_db`), REAL `redis-critical`, REAL `redis-cache`, and REAL `rabbitmq` (`/bt3`).

Designed to run cleanly under both `pytest` and `python -m unittest` inside `bt3_internal`
(skipped automatically on hosts where internal service hostnames are not directly reachable).
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
import hmac
from hashlib import sha256
import os
import socket
import unittest
from unittest.mock import patch
from uuid import UUID, uuid4

import httpx
from sqlalchemy import text


def _in_bt3_network() -> bool:
    if os.environ.get("BT3_IN_NETWORK_SUITE") == "1":
        return True
    try:
        socket.gethostbyname("postgres")
        socket.gethostbyname("redis-critical")
        return True
    except OSError:
        return False


@unittest.skipUnless(_in_bt3_network(), "Requires direct bt3_internal network access to postgres/redis/rabbitmq")
class FourServiceInProcessContractTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.tag = uuid4().hex[:6]
        self.pay_secret = os.environ["SIMULATED_PAYMENT_SECRET"]
        self.internal_secret = os.environ["INTERNAL_SERVICE_SECRET"]
        self.created_users: list[str] = []
        self.created_books: list[str] = []
        self.created_tags: list[str] = []
        self.created_listings: list[str] = []
        self.created_activities: list[str] = []
        self.created_orders: list[str] = []

    async def test_end_to_end_four_service_contracts_workers_saga_flash_and_reconciliation(self) -> None:
        from bt_common.http_client import (
            BARRIER_RPC_TIMEOUT,
            READ_SUMMARY_TIMEOUT,
            RECOVERY_RPC_TIMEOUT,
            RESERVATION_RPC_TIMEOUT,
            InternalHTTPClient,
            InternalTimeoutError,
            TimeoutProfile,
        )
        from bt_common.messaging import (
            COMMANDS_EXCHANGE,
            EVENTS_EXCHANGE,
            INVENTORY_COMMANDS_DLQ,
            INVENTORY_COMMANDS_QUEUE,
            INVENTORY_COMMANDS_ROUTING_KEYS,
            INVENTORY_FLASH_REPLIES_DLQ,
            INVENTORY_FLASH_REPLIES_QUEUE,
            INVENTORY_FLASH_REPLIES_ROUTING_KEYS,
            INVENTORY_PROJECTIONS_DLQ,
            INVENTORY_PROJECTIONS_QUEUE,
            INVENTORY_PROJECTIONS_ROUTING_KEYS,
            ORDER_FLASH_ORDERS_DLQ,
            ORDER_FLASH_ORDERS_QUEUE,
            ORDER_FLASH_ORDERS_ROUTING_KEYS,
            ORDER_REPLIES_DLQ,
            ORDER_REPLIES_QUEUE,
            ORDER_REPLIES_ROUTING_KEYS,
            RabbitMQOutboxRelay,
            RabbitMQPublisher,
            TransactionalInboxConsumer,
            export_rabbitmq_queue_metrics,
            scan_outbox_backlog,
        )
        from services.auth import celery_tasks, mail, outbox as auth_outbox, security_sync
        from services.auth.app import create_app as create_auth_app
        from services.auth.config import reset_settings as reset_auth_settings
        from services.auth.db import dispose_engine as dispose_auth_db, get_session_factory as auth_sessions_fn
        from services.auth.models import AuthOutboxEvent
        from services.auth.security import create_email_token, get_redis as get_auth_redis
        from services.catalog.app import create_app as create_catalog_app
        from services.catalog.config import reset_settings as reset_catalog_settings
        from services.catalog.db import dispose_engine as dispose_catalog_db, get_session_factory as catalog_sessions_fn
        from services.catalog.models import CatalogOutboxEvent
        from services.catalog.outbox import process_one_invalidation
        from services.catalog.service import BookService
        from services.inventory.app import create_app as create_inventory_app
        from services.inventory.config import get_settings as inv_cfg
        from services.inventory.db import (
            dispose_engine as dispose_inventory_db,
            get_session_factory as inventory_sessions_fn,
        )
        from services.inventory.flash.consumer import StreamConsumer
        from services.inventory.flash.notifications import return_cancelled_stock
        from services.inventory.flash.replies import handle_flash_order_reply, make_redis_ledger_sync_hook
        from services.inventory.flash.runtime import SaleKeys, get_flash_redis
        from services.inventory.models import InventoryInboxMessage, InventoryOutboxEvent
        from services.inventory.outbox import RETURN_FLASH_STOCK, process_one_local
        from services.inventory.projections import (
            handle_projection_envelope,
            rebuild_projections,
            reconcile_projections,
        )
        from services.inventory.reservations_service import (
            handle_inventory_command,
            reconcile_inventory,
        )
        from services.order.app import create_app as create_order_app
        from services.order.config import get_settings as ord_cfg
        from services.order.db import dispose_engine as dispose_order_db, get_session_factory as order_sessions_fn
        from services.order.models import OrderInboxMessage, OrderOutboxEvent
        from services.order.reconciliation import reconcile_sagas_and_inventory, redrive_stuck_settlements
        from services.order.service import (
            OrderService,
            handle_flash_stock_reserved,
            handle_order_reply,
            recover_next_inflight_saga,
        )

        # Configure per-service DATABASE_URL overrides via monkeypatched settings singletons
        auth_url = os.environ["COV_AUTH_DATABASE_URL"]
        cat_url = os.environ["COV_CATALOG_DATABASE_URL"]
        inv_url = os.environ["COV_INVENTORY_DATABASE_URL"]
        ord_url = os.environ["COV_ORDER_DATABASE_URL"]
        rmq_url = os.environ["RABBITMQ_URL"]

        os.environ["OTEL_TRACES_ENABLED"] = "false"
        os.environ["DATABASE_URL"] = auth_url
        reset_auth_settings()
        from services.auth.config import get_settings as auth_cfg
        auth_s = auth_cfg()
        auth_sessions = auth_sessions_fn()

        os.environ["DATABASE_URL"] = cat_url
        os.environ["BOOK_UV_ENABLED"] = "true"
        os.environ["BOOK_UV_COOKIE_SECURE"] = "false"
        reset_catalog_settings()
        from services.catalog.config import get_settings as cat_cfg
        cat_s = cat_cfg()
        cat_sessions = catalog_sessions_fn()

        os.environ["DATABASE_URL"] = inv_url
        os.environ["FLASH_SALE_TEST_MODE"] = "true"
        os.environ["FLASH_SALE_DEMO_MODE"] = "false"
        inv_cfg.cache_clear()
        inv_s = inv_cfg()
        inv_sessions = inventory_sessions_fn()

        os.environ["DATABASE_URL"] = ord_url
        ord_cfg.cache_clear()
        ord_s = ord_cfg()
        ord_sessions = order_sessions_fn()

        assert auth_s.SERVICE_NAME == "auth" and cat_s.SERVICE_NAME == "catalog"
        assert inv_s.DATABASE_URL and ord_s.DATABASE_URL

        auth_app = create_auth_app()
        catalog_app = create_catalog_app()
        inventory_app = create_inventory_app()
        order_app = create_order_app()

        def _ic(caller: str, target: str, app_obj, timeout: TimeoutProfile = READ_SUMMARY_TIMEOUT) -> InternalHTTPClient:
            return InternalHTTPClient(
                caller_service=caller,
                target_service=target,
                base_url=f"http://{target}-api:8000",
                internal_secret=self.internal_secret,
                timeout=timeout,
                transport=httpx.ASGITransport(app=app_obj),
            )

        c_auth_to_cat = _ic("auth", "catalog", catalog_app)
        c_auth_to_inv = _ic("auth", "inventory", inventory_app)
        c_auth_to_ord = _ic("auth", "order", order_app)
        c_cat_to_auth = _ic("catalog", "auth", auth_app)
        c_cat_to_inv = _ic("catalog", "inventory", inventory_app, BARRIER_RPC_TIMEOUT)
        c_inv_to_auth = _ic("inventory", "auth", auth_app)
        c_inv_to_cat = _ic("inventory", "catalog", catalog_app)
        c_inv_to_ord = _ic("inventory", "order", order_app, RECOVERY_RPC_TIMEOUT)
        c_ord_to_inv = _ic("order", "inventory", inventory_app, RESERVATION_RPC_TIMEOUT)

        rmq_pub = RabbitMQPublisher(rmq_url)

        auth_relay = RabbitMQOutboxRelay(auth_sessions, AuthOutboxEvent, rmq_pub, service_name="auth")
        cat_relay = RabbitMQOutboxRelay(cat_sessions, CatalogOutboxEvent, rmq_pub, service_name="catalog")
        inv_relay = RabbitMQOutboxRelay(inv_sessions, InventoryOutboxEvent, rmq_pub, service_name="inventory")
        ord_relay = RabbitMQOutboxRelay(ord_sessions, OrderOutboxEvent, rmq_pub, service_name="order")

        inv_proj_consumer = TransactionalInboxConsumer(
            amqp_url=rmq_url,
            sessions=inv_sessions,
            inbox_model=InventoryInboxMessage,
            consumer_name="inventory.projections",
            queue_name=INVENTORY_PROJECTIONS_QUEUE,
            dlq_name=INVENTORY_PROJECTIONS_DLQ,
            exchange_name=EVENTS_EXCHANGE,
            routing_keys=INVENTORY_PROJECTIONS_ROUTING_KEYS,
            handler=handle_projection_envelope,
            service_name="inventory",
        )
        inv_cmd_consumer = TransactionalInboxConsumer(
            amqp_url=rmq_url,
            sessions=inv_sessions,
            inbox_model=InventoryInboxMessage,
            consumer_name="inventory.commands",
            queue_name=INVENTORY_COMMANDS_QUEUE,
            dlq_name=INVENTORY_COMMANDS_DLQ,
            exchange_name=COMMANDS_EXCHANGE,
            routing_keys=INVENTORY_COMMANDS_ROUTING_KEYS,
            handler=handle_inventory_command,
            service_name="inventory",
        )
        inv_flash_rep_consumer = TransactionalInboxConsumer(
            amqp_url=rmq_url,
            sessions=inv_sessions,
            inbox_model=InventoryInboxMessage,
            consumer_name="inventory.flash_replies",
            queue_name=INVENTORY_FLASH_REPLIES_QUEUE,
            dlq_name=INVENTORY_FLASH_REPLIES_DLQ,
            exchange_name=EVENTS_EXCHANGE,
            routing_keys=INVENTORY_FLASH_REPLIES_ROUTING_KEYS,
            handler=handle_flash_order_reply,
            service_name="inventory",
            on_after_commit_before_ack=make_redis_ledger_sync_hook(get_flash_redis()),
        )
        ord_rep_consumer = TransactionalInboxConsumer(
            amqp_url=rmq_url,
            sessions=ord_sessions,
            inbox_model=OrderInboxMessage,
            consumer_name="order.replies",
            queue_name=ORDER_REPLIES_QUEUE,
            dlq_name=ORDER_REPLIES_DLQ,
            exchange_name=EVENTS_EXCHANGE,
            routing_keys=ORDER_REPLIES_ROUTING_KEYS,
            handler=handle_order_reply,
            service_name="order",
        )
        ord_flash_consumer = TransactionalInboxConsumer(
            amqp_url=rmq_url,
            sessions=ord_sessions,
            inbox_model=OrderInboxMessage,
            consumer_name="order.flash_orders",
            queue_name=ORDER_FLASH_ORDERS_QUEUE,
            dlq_name=ORDER_FLASH_ORDERS_DLQ,
            exchange_name=EVENTS_EXCHANGE,
            routing_keys=ORDER_FLASH_ORDERS_ROUTING_KEYS,
            handler=handle_flash_stock_reserved,
            service_name="order",
        )

        stop_consumers = asyncio.Event()
        consumer_tasks = [
            asyncio.create_task(c.run_forever(stop_consumers))
            for c in (
                inv_proj_consumer,
                inv_cmd_consumer,
                inv_flash_rep_consumer,
                ord_rep_consumer,
                ord_flash_consumer,
            )
        ]

        async def _pump_all() -> None:
            for _ in range(3):
                # Drain Auth LOCAL_CELERY outbox (security_sync & verify_email) + RABBITMQ relays
                while (claim := await auth_outbox.claim_next_local(auth_sessions)) is not None:
                    await auth_outbox.record_publish(auth_sessions, claim, published=True)
                    await auth_outbox.consume_external(
                        auth_sessions,
                        claim,
                        {
                            auth_outbox.VERIFY_EMAIL: lambda _s, _p: asyncio.sleep(0),
                            auth_outbox.SYNC_SECURITY_STATE: lambda s, p: auth_outbox.deliver_security_sync(
                                s, p, redis_client=get_auth_redis()
                            ),
                        },
                    )
                await process_one_invalidation(cat_sessions)
                await auth_relay.drain(max_batch=50)
                await cat_relay.drain(max_batch=50)
                await inv_relay.drain(max_batch=50)
                await ord_relay.drain(max_batch=50)
                while await process_one_local(inv_sessions, {RETURN_FLASH_STOCK: return_cancelled_stock}):
                    pass
                await asyncio.sleep(0.15)

        try:
            async with (
                auth_app.router.lifespan_context(auth_app),
                catalog_app.router.lifespan_context(catalog_app),
                inventory_app.router.lifespan_context(inventory_app),
                order_app.router.lifespan_context(order_app),
                httpx.AsyncClient(transport=httpx.ASGITransport(app=auth_app), base_url="http://localhost") as ac,
                httpx.AsyncClient(transport=httpx.ASGITransport(app=catalog_app), base_url="http://localhost") as cc,
                httpx.AsyncClient(transport=httpx.ASGITransport(app=inventory_app), base_url="http://localhost") as ic,
                httpx.AsyncClient(transport=httpx.ASGITransport(app=order_app), base_url="http://localhost") as oc,
            ):
                auth_app.state.catalog_client = c_auth_to_cat
                auth_app.state.inventory_client = c_auth_to_inv
                auth_app.state.order_client = c_auth_to_ord
                catalog_app.state.auth_client = c_cat_to_auth
                catalog_app.state.trade_client = c_cat_to_inv
                inventory_app.state.auth_client = c_inv_to_auth
                inventory_app.state.catalog_client = c_inv_to_cat
                inventory_app.state.order_client = c_inv_to_ord
                order_app.state.inventory_client = c_ord_to_inv

                # Warm DB & Redis pools over localhost tunnel before 1.0s readiness probe
                for sf in (auth_sessions, cat_sessions, inv_sessions, ord_sessions):
                    async with sf() as s:
                        await s.execute(text("SELECT 1"))
                await get_auth_redis().ping()
                await get_flash_redis().ping()

                # 1. Health & Metrics across all 4 services
                for client in (ac, cc, ic, oc):
                    self.assertEqual((await client.get("/health/live")).status_code, 200)
                    self.assertEqual((await client.get("/health/ready")).status_code, 200)
                    self.assertEqual((await client.get("/internal/health/ready")).status_code, 200)
                    self.assertEqual((await client.get("/metrics")).status_code, 200)

                # Clear single-IP auth rate limit keys
                await get_auth_redis().eval(
                    "local ks=redis.call('KEYS','booktrade:bt3:*limit:v1:*'); if #ks>0 then return redis.call('DEL', unpack(ks)) end; return 0",
                    0,
                )

                # 2. Auth full lifecycle: signup, duplicate 409, unverified login 403, resend, verify, login,
                #    password reset request + confirm, security update, refresh rotation, /auth/me, logout
                users = {}
                for role_name in ("seller", "b1", "b2", "b3", "admin"):
                    uname = f"{role_name[:2]}{self.tag}"[:8]
                    email = f"{role_name}-{self.tag}@example.org"
                    pw = "ContractPass123!"
                    r = await ac.post(
                        "/api/v1/auth/signup",
                        json={"email": email, "username": uname, "first_name": "T", "last_name": "U", "password": pw},
                    )
                    self.assertEqual(r.status_code, 201, r.text)
                    uid = r.json()["user"]["uid"]
                    self.created_users.append(uid)

                    if role_name == "seller":
                        dup = await ac.post(
                            "/api/v1/auth/signup",
                            json={"email": email, "username": uname, "first_name": "T", "last_name": "U", "password": pw},
                        )
                        self.assertIn(dup.status_code, (400, 403, 409))
                        unv = await ac.post("/api/v1/auth/login", json={"email": email, "password": pw})
                        self.assertEqual(unv.status_code, 403)
                        rs = await ac.post("/api/v1/auth/resend-verification", json={"email": email, "password": pw})
                        self.assertEqual(rs.status_code, 200, rs.text)

                    vtok = create_email_token(UUID(uid), "verify")
                    self.assertEqual((await ac.get(f"/api/v1/auth/verify/{vtok}")).status_code, 200)
                    if role_name == "admin":
                        async with auth_sessions.begin() as s:
                            await s.execute(text("UPDATE users SET role='admin' WHERE uid=CAST(:u AS uuid)"), {"u": uid})
                    await _pump_all()
                    lg = await ac.post("/api/v1/auth/login", json={"email": email, "password": pw})
                    self.assertEqual(lg.status_code, 200, lg.text)
                    toks = lg.json()
                    users[role_name] = {
                        "uid": uid,
                        "email": email,
                        "headers": {"Authorization": f"Bearer {toks['access_token']}"},
                        "refresh": toks["refresh_token"],
                    }

                # Password reset + refresh + logout on b3
                self.assertEqual(
                    (await ac.post("/api/v1/auth/password-reset-request", json={"email": users["b3"]["email"]})).status_code,
                    200,
                )
                async with auth_sessions() as s:
                    from services.auth.models import AuthUser
                    from services.auth.security import create_password_reset_token
                    u3 = await s.get(AuthUser, UUID(users["b3"]["uid"]))
                    rtok = create_password_reset_token(u3)
                rcf = await ac.post(
                    f"/api/v1/auth/password-reset-confirm/{rtok}",
                    json={"new_password": "NewPass456!", "confirm_new_password": "NewPass456!"},
                )
                self.assertEqual(rcf.status_code, 200, rcf.text)
                await _pump_all()
                lg3 = (await ac.post("/api/v1/auth/login", json={"email": users["b3"]["email"], "password": "NewPass456!"})).json()
                rf3 = await ac.get("/api/v1/auth/refresh_token", headers={"Authorization": f"Bearer {lg3['refresh_token']}"})
                self.assertEqual(rf3.status_code, 200)
                lo3 = await ac.get("/api/v1/auth/logout", headers={"Authorization": f"Bearer {rf3.json()['access_token']}"})
                self.assertEqual(lo3.status_code, 200)

                # Exercise Auth mail, admin security update, and celery_tasks helpers
                self.assertIn("/api/v1/auth/verify/", mail.email_link("verify", "abc"))
                self.assertTrue(security_sync.create_email_token(uuid4(), "reset"))
                celery_tasks.consumption_probe(str(uuid4()))

                seller = users["seller"]
                b1 = users["b1"]
                b2 = users["b2"]
                admin = users["admin"]
                sec_up = await ac.patch(
                    f"/api/v1/auth/users/{users['b3']['uid']}/security",
                    headers=admin["headers"],
                    json={"is_active": False},
                )
                self.assertEqual(sec_up.status_code, 200, sec_up.text)
                await _pump_all()

                # 3. Catalog: tags, books, cache cold/hot, UV, popular ranking, favorites, reviews, deletion barrier
                tr = await cc.post("/api/v1/tags/", headers=admin["headers"], json={"name": f"tag-{self.tag}"})
                self.assertEqual(tr.status_code, 201, tr.text)
                tuid = tr.json()["uid"]
                self.created_tags.append(tuid)
                self.assertEqual((await cc.get("/api/v1/tags/", headers=admin["headers"])).status_code, 200)
                self.assertEqual((await cc.get("/api/v1/books/tags")).status_code, 200)

                b_ids = []
                for idx in range(2):
                    br = await cc.post(
                        "/api/v1/books/",
                        headers=seller["headers"],
                        json={
                            "title": f"Contract Book {idx} {self.tag}",
                            "author": "Contract Author",
                            "publisher": "BT3 Press",
                            "published_date": "2024-06-01",
                            "page_count": 240,
                            "language": "zh",
                        },
                    )
                    self.assertEqual(br.status_code, 201, br.text)
                    b_ids.append(br.json()["uid"])
                    self.created_books.append(br.json()["uid"])

                b_main, b_del = b_ids
                await cc.post(
                    f"/api/v1/tags/book/{b_main}/tags",
                    headers=admin["headers"],
                    json={"tags": [{"name": f"tag-{self.tag}"}]},
                )
                # Cold miss -> warm hit + UV cookie + popular ranking
                d1 = await cc.get(f"/api/v1/books/{b_main}")
                self.assertEqual(d1.status_code, 200)
                d2 = await cc.get(f"/api/v1/books/{b_main}", cookies=d1.cookies)
                self.assertEqual(d2.status_code, 200)
                self.assertEqual((await cc.get("/api/v1/books/?q=Contract")).status_code, 200)
                self.assertEqual((await cc.get(f"/api/v1/books/user/{seller['uid']}", headers=seller["headers"])).status_code, 200)
                self.assertEqual((await cc.get("/api/v1/books/popular")).status_code, 200)
                self.assertEqual((await cc.get("/api/v1/analytics/uv", headers=admin["headers"])).status_code, 200)

                # Update book -> cache invalidation outbox + RabbitMQ projection update
                up_b = await cc.patch(
                    f"/api/v1/books/{b_main}",
                    headers=seller["headers"],
                    json={"title": f"Contract Book Updated {self.tag}"},
                )
                self.assertEqual(up_b.status_code, 200)
                await _pump_all()

                # Favorites & Reviews
                self.assertEqual((await cc.put(f"/api/v1/favorites/{b_main}", headers=b1["headers"])).status_code, 204)
                self.assertEqual((await cc.get("/api/v1/favorites/", headers=b1["headers"])).status_code, 200)
                self.assertEqual((await cc.delete(f"/api/v1/favorites/{b_main}", headers=b1["headers"])).status_code, 204)

                rv = await cc.post(
                    f"/api/v1/reviews/book/{b_main}",
                    headers=b1["headers"],
                    json={"rating": 5, "review_text": "Excellent microservice design"},
                )
                self.assertIn(rv.status_code, (200, 201), rv.text)
                rv_uid = rv.json()["uid"]
                self.assertEqual((await cc.get(f"/api/v1/reviews/{rv_uid}", headers=b1["headers"])).status_code, 200)
                self.assertEqual((await cc.get("/api/v1/reviews/", headers=admin["headers"])).status_code, 200)
                self.assertEqual(
                    (await cc.patch(f"/api/v1/reviews/{rv_uid}", headers=b1["headers"], json={"rating": 4, "review_text": "Updated review"})).status_code,
                    200,
                )
                self.assertIn((await cc.delete(f"/api/v1/reviews/{rv_uid}", headers=b1["headers"])).status_code, (200, 204))

                # 4. Inventory Listings + Catalog Deletion Barrier
                lr = await ic.post(
                    "/api/v1/listings/",
                    headers=seller["headers"],
                    json={"book_uid": b_main, "price_cents": 2200, "condition": "LIKE_NEW", "stock": 15},
                )
                self.assertEqual(lr.status_code, 201, lr.text)
                l_main = lr.json()["uid"]
                self.created_listings.append(l_main)

                # Deletion barrier rejects deleting b_main while ACTIVE listing exists (409), succeeds on b_del (204)
                self.assertEqual((await cc.delete(f"/api/v1/books/{b_main}", headers=seller["headers"])).status_code, 409)
                self.assertIn((await cc.delete(f"/api/v1/books/{b_del}", headers=seller["headers"])).status_code, (200, 204))
                await BookService().recover_stuck_deleting_books(cat_sessions, c_cat_to_inv)
                await _pump_all()

                # Listing price update, restock, stock adjust, public search, /listings/me
                self.assertEqual(
                    (await ic.patch(f"/api/v1/listings/{l_main}", headers=seller["headers"], json={"price_cents": 2000})).status_code,
                    200,
                )
                self.assertEqual(
                    (await ic.post(f"/api/v1/listings/{l_main}/stock/restock", headers=seller["headers"], json={"quantity": 3})).status_code,
                    200,
                )
                self.assertEqual(
                    (await ic.patch(f"/api/v1/listings/{l_main}/stock", headers=seller["headers"], json={"delta": 1})).status_code,
                    200,
                )
                self.assertEqual((await ic.get("/api/v1/listings/?q=Contract&in_stock=true")).status_code, 200)
                self.assertEqual((await ic.get("/api/v1/listings/me", headers=seller["headers"])).status_code, 200)
                self.assertEqual((await ic.get(f"/api/v1/listings/{l_main}?include_context=true")).status_code, 200)
                self.assertEqual((await ic.get(f"/api/v1/listings/{l_main}")).status_code, 200)

                # 5. Ordinary Order Saga: Sync 201 + Idempotent Replay 200 + Conflict 409 + Payment Pivot + Commit Settlement
                ik1 = f"cov-ord1-{self.tag}"
                o1 = await oc.post(
                    "/api/v1/orders/",
                    headers={**b1["headers"], "Idempotency-Key": ik1},
                    json={"listing_uid": l_main, "quantity": 2},
                )
                self.assertEqual(o1.status_code, 201, o1.text)
                o1_uid = o1.json()["uid"]
                self.created_orders.append(o1_uid)

                # Replay -> 200, different quantity -> 409, insufficient stock -> 409
                self.assertEqual(
                    (await oc.post("/api/v1/orders/", headers={**b1["headers"], "Idempotency-Key": ik1}, json={"listing_uid": l_main, "quantity": 2})).status_code,
                    200,
                )
                self.assertEqual(
                    (await oc.post("/api/v1/orders/", headers={**b1["headers"], "Idempotency-Key": ik1}, json={"listing_uid": l_main, "quantity": 3})).status_code,
                    409,
                )
                self.assertEqual(
                    (await oc.post("/api/v1/orders/", headers={**b1["headers"], "Idempotency-Key": f"cov-insuf-{self.tag}"}, json={"listing_uid": l_main, "quantity": 999})).status_code,
                    409,
                )

                # Payment Pivot + replay + amount mismatch + RabbitMQ CommitReservation round-trip
                txn1 = f"txn-{o1_uid[:8]}"
                sig_bad = hmac.new(self.pay_secret.encode(), f"{o1_uid}:{txn1}:999".encode(), sha256).hexdigest()
                self.assertEqual(
                    (await oc.post("/api/v1/orders/payments/simulated", headers={"X-Simulated-Payment-Signature": sig_bad}, json={"order_uid": o1_uid, "txn_id": txn1, "amount_cents": 999})).status_code,
                    409,
                )
                sig1 = hmac.new(self.pay_secret.encode(), f"{o1_uid}:{txn1}:4000".encode(), sha256).hexdigest()
                p1 = await oc.post(
                    "/api/v1/orders/payments/simulated",
                    headers={"X-Simulated-Payment-Signature": sig1},
                    json={"order_uid": o1_uid, "txn_id": txn1, "amount_cents": 4000},
                )
                self.assertEqual(p1.status_code, 200, p1.text)
                self.assertEqual(
                    (await oc.post("/api/v1/orders/payments/simulated", headers={"X-Simulated-Payment-Signature": sig1}, json={"order_uid": o1_uid, "txn_id": txn1, "amount_cents": 4000})).status_code,
                    200,
                )
                await _pump_all()

                # Ordinary Order 2: Buyer Cancel + ReleaseReservation round-trip
                o2 = await oc.post(
                    "/api/v1/orders/",
                    headers={**b2["headers"], "Idempotency-Key": f"cov-ord2-{self.tag}"},
                    json={"listing_uid": l_main, "quantity": 1},
                )
                self.assertEqual(o2.status_code, 201)
                o2_uid = o2.json()["uid"]
                self.created_orders.append(o2_uid)
                self.assertEqual((await oc.post(f"/api/v1/orders/{o2_uid}/cancel", headers=b2["headers"])).status_code, 200)
                await _pump_all()

                # Ordinary Order 3: Expiry sweeper (`cancel_next_expired`)
                o3 = await oc.post(
                    "/api/v1/orders/",
                    headers={**b1["headers"], "Idempotency-Key": f"cov-ord3-{self.tag}"},
                    json={"listing_uid": l_main, "quantity": 1},
                )
                self.assertEqual(o3.status_code, 201)
                o3_uid = o3.json()["uid"]
                self.created_orders.append(o3_uid)
                async with ord_sessions.begin() as s:
                    await s.execute(
                        text("UPDATE orders SET created_at = now() - interval '2 hours', expires_at = now() - interval '1 hour' WHERE uid = CAST(:u AS uuid)"),
                        {"u": o3_uid},
                    )
                async with ord_sessions() as s:
                    await OrderService().cancel_next_expired(s)
                await _pump_all()

                # Ordinary Order 4 & 5: 202 Timeout Unknown-Path -> Saga Recovery (201) & In-Flight Cancel Tombstone!
                orig_post = c_ord_to_inv.post

                async def _timeout_post(*_a, **_kw):
                    raise InternalTimeoutError("simulated reserve read timeout")

                c_ord_to_inv.post = _timeout_post  # type: ignore[method-assign]
                try:
                    o4 = await oc.post(
                        "/api/v1/orders/",
                        headers={**b1["headers"], "Idempotency-Key": f"cov-202a-{self.tag}"},
                        json={"listing_uid": l_main, "quantity": 1},
                    )
                    o5 = await oc.post(
                        "/api/v1/orders/",
                        headers={**b2["headers"], "Idempotency-Key": f"cov-202b-{self.tag}"},
                        json={"listing_uid": l_main, "quantity": 1},
                    )
                finally:
                    c_ord_to_inv.post = orig_post  # type: ignore[method-assign]

                self.assertEqual(o4.status_code, 202)
                self.assertEqual(o5.status_code, 202)
                o4_uid = o4.json()["uid"]
                o5_uid = o5.json()["uid"]
                self.created_orders.extend([o4_uid, o5_uid])

                # Query /orders/me and /orders/{uid} while IN_FLIGHT, and cancel o5 while IN_FLIGHT!
                self.assertEqual((await oc.get("/api/v1/orders/me", headers=b1["headers"])).status_code, 200)
                self.assertEqual((await oc.get(f"/api/v1/orders/{o4_uid}", headers=b1["headers"])).status_code, 200)
                self.assertEqual((await oc.post(f"/api/v1/orders/{o5_uid}/cancel", headers=b2["headers"])).status_code, 200)
                await _pump_all()

                # Force next_retry_at <= now() and run recover_next_inflight_saga
                async with ord_sessions.begin() as s:
                    await s.execute(
                        text("UPDATE saga_operations SET next_retry_at = now() - interval '1 second' WHERE order_uid = ANY(CAST(:u AS uuid[]))"),
                        {"u": [o4_uid, o5_uid]},
                    )
                while await recover_next_inflight_saga(ord_sessions, c_ord_to_inv):
                    pass
                await _pump_all()
                # Cancel recovered o4 cleanly too
                self.assertEqual((await oc.post(f"/api/v1/orders/{o4_uid}/cancel", headers=b1["headers"])).status_code, 200)
                await _pump_all()

                # Check /auth/me cross-service summary aggregation!
                me_r = await ac.get("/api/v1/auth/me", headers=seller["headers"])
                self.assertEqual(me_r.status_code, 200)

                # 6. Cross-Service Flash Sale: First verify fail-closed host guard (404 when pg.host != 'postgres'),
                #    then exercise full Flash Create -> Activate -> Admit (202 + replay + sold_out 409) ->
                #    StreamConsumer -> RabbitMQ Order -> Reply -> Poll -> Simulate Payment -> Cancel + Return ->
                #    Recover gen 1->2 -> Audit Reconciliation -> Close!
                now = datetime.now(UTC)
                self.assertEqual(
                    (
                        await ic.post(
                            "/api/v1/flash-sales/",
                            headers=seller["headers"],
                            json={
                                "listing_uid": l_main,
                                "admission_mode": "REDIS",
                                "price_cents": 999,
                                "quota": 2,
                                "starts_at": (now - timedelta(minutes=1)).isoformat(),
                                "ends_at": (now + timedelta(minutes=30)).isoformat(),
                            },
                        )
                    ).status_code,
                    404,
                )

                with (
                    patch("services.inventory.routes.isolated_mode", return_value=True),
                    patch("services.order.routes._flash_isolated_mode", return_value=True),
                ):
                    fa = await ic.post(
                        "/api/v1/flash-sales/",
                        headers=seller["headers"],
                        json={
                            "listing_uid": l_main,
                            "admission_mode": "REDIS",
                            "price_cents": 999,
                            "quota": 2,
                            "starts_at": (now - timedelta(minutes=1)).isoformat(),
                            "ends_at": (now + timedelta(minutes=30)).isoformat(),
                        },
                    )
                    self.assertEqual(fa.status_code, 201, fa.text)
                    auid = fa.json()["uid"]
                    self.created_activities.append(auid)
                    self.assertEqual((await ic.get("/api/v1/flash-sales/capabilities")).status_code, 200)
                    self.assertEqual((await ic.get("/api/v1/flash-sales/")).status_code, 200)
                    self.assertEqual((await ic.get(f"/api/v1/flash-sales/{auid}")).status_code, 200)
                    self.assertEqual((await ic.post(f"/api/v1/flash-sales/{auid}/activate", headers=seller["headers"])).status_code, 200)

                    fp1 = await ic.post(
                        f"/api/v1/flash-sales/{auid}/purchase",
                        headers={**b1["headers"], "Idempotency-Key": f"fp1-{self.tag}", "X-Flash-Generation": "1"},
                        json={"quantity": 1, "expected_price_cents": 999},
                    )
                    # Same-key replay in Redis Lua
                    fp1_rep = await ic.post(
                        f"/api/v1/flash-sales/{auid}/purchase",
                        headers={**b1["headers"], "Idempotency-Key": f"fp1-{self.tag}", "X-Flash-Generation": "1"},
                        json={"quantity": 1, "expected_price_cents": 999},
                    )
                    fp2 = await ic.post(
                        f"/api/v1/flash-sales/{auid}/purchase",
                        headers={**b2["headers"], "Idempotency-Key": f"fp2-{self.tag}", "X-Flash-Generation": "1"},
                        json={"quantity": 1, "expected_price_cents": 999},
                    )
                    self.assertEqual(fp1.status_code, 202)
                    self.assertEqual(fp1_rep.status_code, 202)
                    self.assertEqual(fp2.status_code, 202)
                    # 3rd buyer hits sold_out (409) directly from Redis Lua!
                    fp3 = await ic.post(
                        f"/api/v1/flash-sales/{auid}/purchase",
                        headers={**admin["headers"], "Idempotency-Key": f"fp3-{self.tag}", "X-Flash-Generation": "1"},
                        json={"quantity": 1, "expected_price_cents": 999},
                    )
                    self.assertEqual(fp3.status_code, 409)

                    # Poll Redis StreamConsumer in-process!
                    sc = StreamConsumer(get_flash_redis(), inv_sessions, SaleKeys(UUID(auid), 1), f"cov-{self.tag}")
                    await sc.poll(count=16)
                    await _pump_all()
                    await asyncio.sleep(0.35)
                    await _pump_all()

                    res1 = (await ic.get(f"/api/v1/flash-sales/requests/{fp1.json()['request_id']}", headers=b1["headers"])).json()
                    res2 = (await ic.get(f"/api/v1/flash-sales/requests/{fp2.json()['request_id']}", headers=b2["headers"])).json()
                    self.assertEqual(res1["status"], "SUCCEEDED", res1)
                    self.assertEqual(res2["status"], "SUCCEEDED", res2)
                    self.created_orders.extend([res1["order_uid"], res2["order_uid"]])

                    # Simulate flash payment on res1, cancel res2 (triggering flash.stock.return to Redis!)
                    self.assertEqual(
                        (await oc.post(f"/api/v1/flash-sales/orders/{res1['order_uid']}/simulate-payment", headers=b1["headers"])).status_code,
                        200,
                    )
                    self.assertEqual(
                        (await oc.post(f"/api/v1/orders/{res2['order_uid']}/cancel", headers=b2["headers"])).status_code,
                        200,
                    )
                    await _pump_all()
                    await asyncio.sleep(0.25)
                    await _pump_all()

                    # Recover gen 1 -> 2, reconcile, and close!
                    self.assertEqual(
                        (await ic.post(f"/api/v1/flash-sales/{auid}/recover", headers={**seller["headers"], "X-Flash-Generation": "1"})).status_code,
                        200,
                    )
                    rec_resp = await ic.get(f"/api/v1/flash-sales/{auid}/reconciliation", headers=seller["headers"])
                    self.assertEqual(rec_resp.status_code, 200)
                    self.assertTrue(all(v == 0 for v in rec_resp.json().values()), rec_resp.json())
                    self.assertEqual((await ic.post(f"/api/v1/flash-sales/{auid}/close", headers=seller["headers"])).status_code, 200)

                # Additional domain error & lifecycle edges (403/404/409, tag update, listing deactivate)
                self.assertEqual((await oc.get(f"/api/v1/orders/{uuid4()}", headers=b1["headers"])).status_code, 404)
                self.assertEqual((await oc.get(f"/api/v1/orders/{o1_uid}", headers=b2["headers"])).status_code, 403)
                self.assertEqual((await oc.post(f"/api/v1/orders/{o1_uid}/cancel", headers=b1["headers"])).status_code, 409)
                self.assertEqual((await ic.post(f"/api/v1/listings/{l_main}/deactivate", headers=seller["headers"])).status_code, 200)
                self.assertEqual((await cc.put(f"/api/v1/tags/{tuid}", headers=admin["headers"], json={"name": f"tag2-{self.tag}"})).status_code, 200)

                # 7. Projections rebuild/reconcile, Inventory local reconcile, Order/Saga reconcile & redrive, MQ metrics!
                await scan_outbox_backlog(cat_sessions, CatalogOutboxEvent, service_name="catalog")
                await scan_outbox_backlog(inv_sessions, InventoryOutboxEvent, service_name="inventory")
                await scan_outbox_backlog(ord_sessions, OrderOutboxEvent, service_name="order", channels=("RABBITMQ",))
                await export_rabbitmq_queue_metrics(rmq_url)
                async with inv_sessions() as s:
                    inv_local = await reconcile_inventory(s, stale_threshold_seconds=300)
                self.assertTrue(inv_local["ok"], inv_local)
                await redrive_stuck_settlements(ord_sessions, c_ord_to_inv, min_age_seconds=30)
                ord_rec = await reconcile_sagas_and_inventory(ord_sessions, c_ord_to_inv)
                self.assertEqual(ord_rec["dangling_reservations_count"], 0)
                await rebuild_projections(inv_sessions, catalog_client=c_inv_to_cat, auth_client=c_inv_to_auth)
                proj_rec = await reconcile_projections(inv_sessions, catalog_client=c_inv_to_cat, auth_client=c_inv_to_auth)
                self.assertTrue(proj_rec["ok"], proj_rec)
        finally:
            stop_consumers.set()
            await asyncio.gather(*consumer_tasks, return_exceptions=True)
            await rmq_pub.close()

            # Clean all synthetic rows created by this test across all 4 databases
            if self.created_orders:
                async with ord_sessions.begin() as s:
                    await s.execute(text("DELETE FROM saga_operations WHERE order_uid = ANY(CAST(:u AS uuid[]))"), {"u": self.created_orders})
                    await s.execute(text("DELETE FROM orders WHERE uid = ANY(CAST(:u AS uuid[]))"), {"u": self.created_orders})
                    await s.execute(text("DELETE FROM outbox_events WHERE status IN ('PUBLISHED','COMPLETED')"))
            if self.created_listings or self.created_users:
                async with inv_sessions.begin() as s:
                    if self.created_activities:
                        await s.execute(text("DELETE FROM flash_requests WHERE activity_uid = ANY(CAST(:a AS uuid[]))"), {"a": self.created_activities})
                    if self.created_listings:
                        await s.execute(text("DELETE FROM inventory_reservations WHERE listing_uid = ANY(CAST(:l AS uuid[]))"), {"l": self.created_listings})
                        await s.execute(text("DELETE FROM flash_activities WHERE listing_uid = ANY(CAST(:l AS uuid[]))"), {"l": self.created_listings})
                        await s.execute(text("DELETE FROM listings WHERE uid = ANY(CAST(:l AS uuid[]))"), {"l": self.created_listings})
                    if self.created_books:
                        await s.execute(text("DELETE FROM book_catalog_projection WHERE book_uid = ANY(CAST(:b AS uuid[]))"), {"b": self.created_books})
                    if self.created_users:
                        await s.execute(text("DELETE FROM seller_projection WHERE user_uid = ANY(CAST(:u AS uuid[]))"), {"u": self.created_users})
                    await s.execute(text("DELETE FROM outbox_events WHERE status IN ('PUBLISHED','COMPLETED')"))
            if self.created_books or self.created_tags:
                async with cat_sessions.begin() as s:
                    if self.created_books:
                        await s.execute(text("DELETE FROM books WHERE uid = ANY(CAST(:b AS uuid[]))"), {"b": self.created_books})
                    if self.created_tags:
                        await s.execute(text("DELETE FROM tags WHERE uid = ANY(CAST(:t AS uuid[]))"), {"t": self.created_tags})
                    await s.execute(text("DELETE FROM outbox_events WHERE status IN ('PUBLISHED','COMPLETED')"))
            if self.created_users:
                async with auth_sessions.begin() as s:
                    await s.execute(text("DELETE FROM users WHERE uid = ANY(CAST(:u AS uuid[]))"), {"u": self.created_users})
                    await s.execute(text("DELETE FROM outbox_events WHERE status IN ('PUBLISHED','COMPLETED')"))

            for c in (
                c_auth_to_cat,
                c_auth_to_inv,
                c_auth_to_ord,
                c_cat_to_auth,
                c_cat_to_inv,
                c_inv_to_auth,
                c_inv_to_cat,
                c_inv_to_ord,
                c_ord_to_inv,
            ):
                await c.aclose()
            await dispose_auth_db()
            await dispose_catalog_db()
            await dispose_inventory_db()
            await dispose_order_db()

    async def test_messaging_outbox_inbox_dlq_and_replay_in_process(self) -> None:
        import aio_pika
        from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

        from bt_common.messaging import (
            EVENTS_EXCHANGE,
            PermanentMessageError,
            RabbitMQOutboxRelay,
            RabbitMQPublisher,
            TransactionalInboxConsumer,
            build_envelope,
            declare_service_queue,
            enqueue_rabbitmq_event,
            export_rabbitmq_queue_metrics,
            get_queue_message_count,
            replay_dlq_messages,
            replay_failed_outbox_event,
            scan_outbox_backlog,
        )
        from services.inventory.models import InventoryInboxMessage, InventoryOutboxEvent

        os.environ["OTEL_TRACES_ENABLED"] = "false"
        inv_url = os.environ["COV_INVENTORY_DATABASE_URL"]
        rmq_url = os.environ["RABBITMQ_URL"]
        engine = create_async_engine(inv_url, pool_size=2, max_overflow=0)
        sessions = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
        pub = RabbitMQPublisher(rmq_url)

        q_name = f"bt3.test.cov.{self.tag}"
        dlq_name = f"{q_name}.dlq"
        rk_ok = f"test.cov.{self.tag}.v1"
        rk_unroutable = f"test.cov.unroutable.{self.tag}.v1"
        created_eids: list[UUID] = []
        calls: list[str] = []
        fail_mode = {"mode": "transient_once"}

        async def _handler(_session: AsyncSession, env) -> None:
            m = fail_mode["mode"]
            if m == "transient_once":
                fail_mode["mode"] = "ok"
                raise RuntimeError("transient_test_failure")
            if m == "permanent":
                raise PermanentMessageError("permanent_poison_pill")
            calls.append(str(env.message_id))

        consumer = TransactionalInboxConsumer(
            amqp_url=rmq_url,
            queue_name=q_name,
            exchange_name=EVENTS_EXCHANGE,
            routing_keys=[rk_ok],
            dlq_name=dlq_name,
            consumer_name=f"cov.{self.tag}",
            sessions=sessions,
            inbox_model=InventoryInboxMessage,
            handler=_handler,
            service_name="inventory",
            max_retries=2,
            retry_base_seconds=0.01,
        )
        relay = RabbitMQOutboxRelay(
            sessions,
            InventoryOutboxEvent,
            pub,
            service_name="inventory",
            max_attempts=2,
            backoff_base_seconds=0.01,
        )

        conn = await aio_pika.connect(rmq_url, timeout=3.0)
        try:
            ch = await conn.channel()
            await declare_service_queue(
                ch,
                queue_name=q_name,
                exchange_name=EVENTS_EXCHANGE,
                routing_keys=[rk_ok],
                dlq_name=dlq_name,
            )

            # 1. Unroutable mandatory event -> retry -> FAILED -> replay_failed_outbox_event
            async with sessions.begin() as s:
                eid_unr = enqueue_rabbitmq_event(
                    s,
                    InventoryOutboxEvent,
                    routing_key=rk_unroutable,
                    event_type=rk_unroutable,
                    producer="inventory",
                    aggregate_id=uuid4(),
                    payload={"x": 1},
                )
                eid_ok = enqueue_rabbitmq_event(
                    s,
                    InventoryOutboxEvent,
                    routing_key=rk_ok,
                    event_type=rk_ok,
                    producer="inventory",
                    aggregate_id=uuid4(),
                    payload={"x": 2},
                )
                created_eids.extend([eid_unr, eid_ok])

            backlog_stats = await scan_outbox_backlog(sessions, InventoryOutboxEvent, service_name="inventory")
            self.assertGreaterEqual(backlog_stats["RABBITMQ"][0], 2)

            await relay.drain(max_batch=10)
            async with sessions.begin() as s:
                await s.execute(
                    text("UPDATE outbox_events SET status='FAILED' WHERE event_id = CAST(:id AS uuid)"),
                    {"id": str(eid_unr)},
                )
            replayed_flag = await replay_failed_outbox_event(
                sessions, InventoryOutboxEvent, eid_unr, operator="cov", reason="test"
            )
            self.assertTrue(replayed_flag)

            # 2. Consume eid_ok: first attempt transient retry -> second attempt processed -> duplicate skipped!
            self.assertGreaterEqual(await get_queue_message_count(rmq_url, q_name), 1)
            depths = await export_rabbitmq_queue_metrics(
                rmq_url, active_queues=(q_name,), dlq_queues=(dlq_name,)
            )
            self.assertIn(q_name, depths)

            r1 = await consumer.consume_once(timeout=2.0)
            self.assertEqual(r1, "retried")
            r2 = await consumer.consume_once(timeout=2.0)
            self.assertEqual(r2, "processed")

            # Republish exact same message_id -> duplicate_skipped; mutated payload -> payload_mismatch_dlq!
            await pub.publish_envelope(
                build_envelope(
                    event_type=rk_ok,
                    producer="inventory",
                    aggregate_id=uuid4(),
                    payload={"x": 2},
                    message_id=eid_ok,
                    correlation_id=eid_ok,
                ),
                routing_key=rk_ok,
                exchange_name=EVENTS_EXCHANGE,
            )
            self.assertEqual(await consumer.consume_once(timeout=2.0), "duplicate_skipped")

            await pub.publish_envelope(
                build_envelope(
                    event_type=rk_ok,
                    producer="inventory",
                    aggregate_id=uuid4(),
                    payload={"x": 999},
                    message_id=eid_ok,
                    correlation_id=eid_ok,
                ),
                routing_key=rk_ok,
                exchange_name=EVENTS_EXCHANGE,
            )
            self.assertEqual(await consumer.consume_once(timeout=2.0), "payload_mismatch_dlq")

            # 3. Permanent error -> DLQ -> replay_dlq_messages -> processed!
            fail_mode["mode"] = "permanent"
            eid_dlq = uuid4()
            await pub.publish_envelope(
                build_envelope(
                    event_type=rk_ok,
                    producer="inventory",
                    aggregate_id=uuid4(),
                    payload={"dlq_test": True},
                    message_id=eid_dlq,
                    correlation_id=eid_dlq,
                ),
                routing_key=rk_ok,
                exchange_name=EVENTS_EXCHANGE,
            )
            self.assertIn(await consumer.consume_once(timeout=2.0), ("dlq", "permanent_dlq", "exhausted_dlq"))
            fail_mode["mode"] = "ok"
            replayed = await replay_dlq_messages(
                rmq_url, dlq_name=dlq_name, target_queue=q_name, operator="cov", reason="test"
            )
            self.assertGreaterEqual(replayed, 1)
            await consumer.consume_once(timeout=2.0)
            await consumer.consume_once(timeout=1.0)
        finally:
            try:
                ch2 = await conn.channel()
                await ch2.queue_delete(q_name)
                await ch2.queue_delete(dlq_name)
            except Exception:
                pass
            await conn.close()
            await pub.close()
            async with sessions.begin() as s:
                if created_eids:
                    await s.execute(
                        text("DELETE FROM outbox_events WHERE event_id = ANY(CAST(:ids AS uuid[]))"),
                        {"ids": [str(x) for x in created_eids]},
                    )
                await s.execute(
                    text("DELETE FROM inbox_messages WHERE consumer = :c"),
                    {"c": f"cov.{self.tag}"},
                )
            await engine.dispose()

