"""BT3-M5-T2 verification: OpenTelemetry distributed tracing (FastAPI, HTTPX, RabbitMQ Outbox/Inbox,
Redis Stream Span Link), Jaeger trace retrieval (ordinary order, payment commit, cancel compensation,
cross-service flash order), Prometheus low-cardinality metrics/alerts, Grafana dashboard, and
observability fail-open isolation.
"""

from __future__ import annotations

import json
from pathlib import Path
import re
import subprocess
import sys
import time
from uuid import UUID, uuid4

import httpx
import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
LIBS_DIR = str(ROOT / "libs")
if LIBS_DIR not in sys.path:
    sys.path.insert(0, LIBS_DIR)
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from bt_common.telemetry import emit, safe_traceparent  # noqa: E402
from bt_common.tracing import (  # noqa: E402
    current_trace_id_hex,
    current_traceparent,
    init_tracing,
    is_sensitive_key,
    normalize_path_template,
    span_link_from_traceparent,
    start_span,
)
from services.order.schemas import SimulatedPaymentModel  # noqa: E402
from services.order.service import payment_signature  # noqa: E402

GATEWAY_URL = "http://127.0.0.1:18180"
JAEGER_URL = "http://127.0.0.1:16686"
PROM_URL = "http://127.0.0.1:19090"
GRAFANA_URL = "http://127.0.0.1:13000"
WSL_PREFIX = ["wsl.exe", "-d", "Ubuntu-24.04", "-u", "root", "--exec"]
UUID_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.I)
FORBIDDEN_PROM_LABELS = frozenset(
    {"user_id", "user_uid", "order_id", "order_uid", "reservation_id", "book_uid", "listing_uid", "email", "jwt", "token"}
)


def _wsl(*args: str, timeout: float = 40.0) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [*WSL_PREFIX, *args],
        text=True,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
        timeout=timeout,
        check=True,
    )


def _obs_ready() -> bool:
    try:
        with httpx.Client(trust_env=False, timeout=2.0) as c:
            return (
                c.get(f"{GATEWAY_URL}/health/ready").status_code == 200
                and c.get(f"{JAEGER_URL}/api/services").status_code == 200
                and c.get(f"{PROM_URL}/-/ready").status_code == 200
                and c.get(f"{GRAFANA_URL}/api/health").status_code == 200
            )
    except Exception:
        return False


def _read_bt3_secret(key: str) -> str:
    out = _wsl("grep", f"^{key}=", "/home/panda/.booktrade-bt3.env").stdout.strip()
    return out.split("=", 1)[1].strip()


def _new_traceparent() -> tuple[str, str]:
    trace_id = uuid4().hex
    span_id = uuid4().hex[:16]
    return trace_id, f"00-{trace_id}-{span_id}-01"


def _create_verified_user(client: httpx.Client, prefix: str) -> tuple[str, str, str]:
    tag = uuid4().hex[:5]
    uname = f"{prefix}{tag}"[:8]
    email = f"{uname}@example.org"
    r_up = client.post(
        f"{GATEWAY_URL}/api/v1/auth/signup",
        json={
            "first_name": "M5",
            "last_name": "Obs",
            "username": uname,
            "email": email,
            "password": "Password123!",
        },
    )
    assert r_up.status_code == 201, r_up.text
    uid = r_up.json()["user"]["uid"]
    _wsl(
        "docker",
        "exec",
        "booktrade-bt3-postgres-1",
        "sh",
        "-c",
        f"psql -U \"$POSTGRES_USER\" -d auth_db -c \"UPDATE users SET is_verified = true, profile_version = profile_version + 1 WHERE uid = '{uid}';\"",
    )
    r_in = client.post(
        f"{GATEWAY_URL}/api/v1/auth/login",
        json={"email": email, "password": "Password123!"},
    )
    assert r_in.status_code == 200, r_in.text
    return uid, uname, r_in.json()["access_token"]


def _wait_jaeger_trace(client: httpx.Client, trace_id: str, expected_services: set[str], *, timeout: float = 25.0) -> dict:
    deadline = time.monotonic() + timeout
    last_trace: dict | None = None
    while time.monotonic() < deadline:
        r = client.get(f"{JAEGER_URL}/api/traces/{trace_id}")
        if r.status_code == 200:
            data = r.json().get("data") or []
            if data:
                trace_obj = data[0]
                last_trace = trace_obj
                svcs = {p["serviceName"] for p in trace_obj.get("processes", {}).values()}
                if expected_services.issubset(svcs):
                    return trace_obj
        time.sleep(0.8)
    found = {p["serviceName"] for p in (last_trace or {}).get("processes", {}).values()}
    raise AssertionError(f"Jaeger trace {trace_id} missing services {expected_services - found} (found={found})")


def _wait_order_saga_settlement(order_uid: str, expected_state: str, *, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        st = _wsl(
            "docker",
            "exec",
            "booktrade-bt3-postgres-1",
            "sh",
            "-c",
            f"psql -U \"$POSTGRES_USER\" -d order_db -tAc \"SELECT settlement_state FROM saga_operations WHERE order_uid = '{order_uid}';\"",
        ).stdout.strip()
        if st == expected_state:
            return
        time.sleep(0.4)
    raise AssertionError(f"Order {order_uid} did not reach settlement_state={expected_state} within {timeout}s")


# ---------------------------------------------------------------------------
# 1. Static & Unit Verification: Tracing Helpers, Scrubbing, Config Files
# ---------------------------------------------------------------------------


def test_tracing_helpers_sensitive_scrubbing_and_observability_configs():
    """Verify W3C traceparent, Span Links, sensitive attribute scrubbing, and observability config validity."""
    init_tracing("unit-test", otlp_endpoint="")

    for bad in ("jwt", "access_token", "password", "authorization", "private_key", "cookie", "internal_secret"):
        assert is_sensitive_key(bad), f"{bad} must be treated as sensitive"
    for ok in ("bt3.order_uid", "bt3.reservation_id", "bt3.event_id", "http.route", "bt3.service"):
        assert not is_sensitive_key(ok)

    tid, tp = _new_traceparent()
    assert safe_traceparent(tp) == tp
    links = span_link_from_traceparent(tp, link_kind="redis_stream")
    assert len(links) == 1 and links[0].attributes["bt3.link_kind"] == "redis_stream"
    assert normalize_path_template(f"/internal/v1/reservations/{uuid4()}") == "/internal/v1/reservations/:id"

    with start_span("parent.op", service="unit-test", parent_traceparent=tp, link_traceparent=tp) as sp:
        assert current_trace_id_hex() == tid
        active_tp = current_traceparent()
        assert active_tp is not None and tid in active_tp
        emit("unit.test.scrub", service="unit-test", order_id=uuid4(), password="NEVER", jwt="NEVER")
        assert sp.is_recording()

    # Validate observability YAML & Grafana dashboard JSON configs cleanly.
    otel_cfg = yaml.safe_load((ROOT / "deploy/bt3/observability/otel-collector.yml").read_text(encoding="utf-8"))
    assert "otlp" in otel_cfg["receivers"]
    prom_cfg = yaml.safe_load((ROOT / "deploy/bt3/observability/prometheus.yml").read_text(encoding="utf-8"))
    assert len(prom_cfg["scrape_configs"]) == 9
    alerts_cfg = yaml.safe_load((ROOT / "deploy/bt3/observability/alerts.yml").read_text(encoding="utf-8"))
    rule_names = {r["alert"] for r in alerts_cfg["groups"][0]["rules"]}
    assert {
        "BT3CircuitBreakerOpen",
        "BT3OutboxBacklogStalled",
        "BT3RabbitMQDLQNonEmpty",
        "BT3SagaBlocked",
        "BT3StaleInventoryReservations",
        "BT3InventoryConservationMismatch",
    }.issubset(rule_names)
    dash = json.loads(
        (ROOT / "deploy/bt3/observability/grafana/dashboards/bt3-overview.json").read_text(encoding="utf-8")
    )
    assert dash["uid"] == "booktrade-bt3-ops" and len(dash["panels"]) >= 10


# ---------------------------------------------------------------------------
# 2. Live End-to-End Observability Verification (Jaeger + Prometheus + Grafana + Fail-Open)
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not _obs_ready(), reason="Live BT3 stack + --profile observability not running")
def test_live_end_to_end_traces_metrics_alerts_grafana_and_fail_open():
    """Verify real ordinary/payment/cancel/flash traces in Jaeger, Prometheus low-cardinality metrics &
    alerts, Grafana dashboard, and fail-open behavior when OTel Collector & Jaeger are stopped.
    """
    sim_secret = _read_bt3_secret("SIMULATED_PAYMENT_SECRET")

    with httpx.Client(trust_env=False, timeout=10.0) as c:
        seller_uid, _, seller_tok = _create_verified_user(c, "m5s")
        buyer_uid, _, buyer_tok = _create_verified_user(c, "m5b")
        seller_h = {"Authorization": f"Bearer {seller_tok}"}
        buyer_h = {"Authorization": f"Bearer {buyer_tok}"}

        # Create book + listing with enough stock for ordinary pay, ordinary cancel, and fail-open order.
        r_book = c.post(
            f"{GATEWAY_URL}/api/v1/books/",
            headers=seller_h,
            json={
                "title": "Observability Tracing Handbook",
                "author": "BT3 Author",
                "publisher": "BT3 Press",
                "published_date": "2026-01-01",
                "page_count": 320,
                "language": "English",
            },
        )
        assert r_book.status_code == 201, r_book.text
        book_uid = r_book.json()["uid"]

        r_lst = c.post(
            f"{GATEWAY_URL}/api/v1/listings/",
            headers=seller_h,
            json={"book_uid": book_uid, "price_cents": 2500, "stock": 10},
        )
        assert r_lst.status_code == 201, r_lst.text
        listing_uid = r_lst.json()["uid"]

        # ------------------------------------------------------------------
        # Flow A: Ordinary Order Creation + Payment Pivot + Async Inventory Commit
        # ------------------------------------------------------------------
        tid_order, tp_order = _new_traceparent()
        r_ord = c.post(
            f"{GATEWAY_URL}/api/v1/orders/",
            headers={**buyer_h, "Idempotency-Key": f"m5-ord-{uuid4().hex[:8]}", "traceparent": tp_order},
            json={"listing_uid": listing_uid, "quantity": 1},
        )
        assert r_ord.status_code == 201, r_ord.text
        assert r_ord.headers.get("X-Trace-ID") == tid_order
        order_uid = r_ord.json()["uid"]

        tid_pay, tp_pay = _new_traceparent()
        txn_id = f"m5txn-{uuid4().hex[:10]}"
        sig = payment_signature(
            SimulatedPaymentModel(order_uid=UUID(order_uid), txn_id=txn_id, amount_cents=2500),
            sim_secret,
        )
        r_pay = c.post(
            f"{GATEWAY_URL}/api/v1/orders/payments/simulated",
            headers={"traceparent": tp_pay, "X-Simulated-Payment-Signature": sig},
            json={"order_uid": order_uid, "txn_id": txn_id, "amount_cents": 2500},
        )
        assert r_pay.status_code == 200, r_pay.text
        _wait_order_saga_settlement(order_uid, "COMMITTED", timeout=20.0)

        # Verify Jaeger captured ordinary order creation across order-api + inventory-api.
        tr_order = _wait_jaeger_trace(c, tid_order, {"booktrade-order", "booktrade-inventory"})
        order_blob = json.dumps(tr_order)
        assert order_uid in order_blob
        assert seller_tok not in order_blob and buyer_tok not in order_blob and "Password123!" not in order_blob

        # Verify Jaeger captured Payment Pivot -> Outbox -> RabbitMQ -> Inventory Commit -> Reply -> Order!
        tr_pay = _wait_jaeger_trace(
            c,
            tid_pay,
            {"booktrade-order", "booktrade-order-worker", "booktrade-inventory-worker"},
        )
        pay_refs = [ref["refType"] for sp in tr_pay["spans"] for ref in sp.get("references", [])]
        assert "FOLLOWS_FROM" in pay_refs, "Async RabbitMQ/Outbox spans must record FOLLOWS_FROM Span Links"
        assert order_uid in json.dumps(tr_pay)

        # ------------------------------------------------------------------
        # Flow B: Ordinary Order Cancel -> Async Inventory Release Compensation
        # ------------------------------------------------------------------
        r_ord2 = c.post(
            f"{GATEWAY_URL}/api/v1/orders/",
            headers={**buyer_h, "Idempotency-Key": f"m5-can-{uuid4().hex[:8]}"},
            json={"listing_uid": listing_uid, "quantity": 1},
        )
        assert r_ord2.status_code == 201, r_ord2.text
        order2_uid = r_ord2.json()["uid"]

        tid_cancel, tp_cancel = _new_traceparent()
        r_can = c.post(
            f"{GATEWAY_URL}/api/v1/orders/{order2_uid}/cancel",
            headers={**buyer_h, "traceparent": tp_cancel},
        )
        assert r_can.status_code == 200, r_can.text
        _wait_order_saga_settlement(order2_uid, "RELEASED", timeout=20.0)

        tr_cancel = _wait_jaeger_trace(
            c,
            tid_cancel,
            {"booktrade-order", "booktrade-order-worker", "booktrade-inventory-worker"},
        )
        assert order2_uid in json.dumps(tr_cancel)

        # ------------------------------------------------------------------
        # Flow C: Cross-Service Flash Order (Redis Stream -> Outbox -> Order -> Reply)
        # ------------------------------------------------------------------
        # Trigger flash admission + Stream + Order + Reply inside isolated inventory_db/order_db
        # without permanently opening default FLASH_SALE_TEST_MODE on the stack!
        tid_flash, tp_flash = _new_traceparent()
        flash_buyer_uid, _, _ = _create_verified_user(c, "m5f")
        flash_driver = f"""
import asyncio, json
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4
from services.inventory.db import get_session_factory, dispose_engine
from services.inventory.flash.admission import activate, submit
from services.inventory.flash.runtime import get_flash_redis, close_flash_redis
from services.inventory.flash.service import FlashSaleService
from services.inventory.schemas import FlashActivityCreate, FlashPurchase
from bt_common.auth_verify import AuthenticatedActor
from bt_common.telemetry import request_context
from bt_common.tracing import init_tracing, shutdown_tracing, start_span
from opentelemetry.trace import SpanKind

async def run():
    init_tracing("inventory")
    sessions = get_session_factory()
    redis = get_flash_redis()
    seller = AuthenticatedActor(uid=UUID("{seller_uid}"), sid=uuid4(), jti=uuid4(), role="user", is_verified=True, cred_ver=1)
    buyer = AuthenticatedActor(uid=UUID("{flash_buyer_uid}"), sid=uuid4(), jti=uuid4(), role="user", is_verified=True, cred_ver=1)
    now = datetime.now(timezone.utc)
    async with sessions() as s:
        act = await FlashSaleService().create(
            FlashActivityCreate(
                listing_uid=UUID("{listing_uid}"),
                price_cents=1800,
                quota=2,
                starts_at=now - timedelta(seconds=5),
                ends_at=now + timedelta(minutes=10),
                admission_mode="REDIS",
            ),
            s,
            actor=seller,
        )
        act = await activate(s, redis, act.uid, seller)
        act_uid, gen = act.uid, act.generation
    with request_context(traceparent="{tp_flash}"):
        with start_span("POST /api/v1/flash-sales/{{activity_uid}}/purchase", service="inventory", kind=SpanKind.SERVER, parent_traceparent="{tp_flash}"):
            res = await submit(
                sessions, redis, act_uid, buyer, "m5-trace-key-1",
                FlashPurchase(expected_price_cents=1800), gen,
            )
    await close_flash_redis()
    await dispose_engine()
    shutdown_tracing()
    print(json.dumps({{"activity_uid": str(act_uid), "request_id": res.request_id, "status": res.status}}))

asyncio.run(run())
"""
        flash_out = subprocess.check_output(
            [*WSL_PREFIX, "docker", "exec", "-i", "booktrade-bt3-inventory-api-1", "python", "-"],
            input=flash_driver,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=30.0,
        ).strip()
        flash_info = json.loads(flash_out.splitlines()[-1])
        assert flash_info["status"] == "QUEUED"
        flash_req_uid = flash_info["request_id"].split(".", 1)[1]

        # Wait for inventory-worker (Stream + Outbox) -> order-worker (Order create + Reply) -> inventory-worker (SUCCEEDED).
        deadline = time.monotonic() + 25.0
        while time.monotonic() < deadline:
            st = _wsl(
                "docker",
                "exec",
                "booktrade-bt3-postgres-1",
                "sh",
                "-c",
                f"psql -U \"$POSTGRES_USER\" -d inventory_db -tAc \"SELECT status || ':' || coalesce(order_uid::text,'') FROM flash_requests WHERE uid = '{flash_req_uid}';\"",
            ).stdout.strip()
            if st == f"SUCCEEDED:{flash_req_uid}":
                break
            time.sleep(0.4)
        else:
            raise AssertionError(f"Flash request {flash_req_uid} did not converge to SUCCEEDED (last={st})")

        # Close flash activity cleanly so no open flash stock lingers after test.
        close_driver = f"""
import asyncio
from uuid import UUID, uuid4
from services.inventory.db import get_session_factory, dispose_engine
from services.inventory.flash.maintenance import maintain
from services.inventory.flash.runtime import get_flash_redis, close_flash_redis
from bt_common.auth_verify import AuthenticatedActor

async def run():
    sessions = get_session_factory()
    redis = get_flash_redis()
    seller = AuthenticatedActor(uid=UUID("{seller_uid}"), sid=uuid4(), jti=uuid4(), role="user", is_verified=True, cred_ver=1)
    async with sessions() as s:
        await maintain(s, redis, UUID("{flash_info['activity_uid']}"), seller, close=True)
    await close_flash_redis()
    await dispose_engine()

asyncio.run(run())
"""
        subprocess.run(
            [*WSL_PREFIX, "docker", "exec", "-i", "booktrade-bt3-inventory-api-1", "python", "-"],
            input=close_driver,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=True,
            timeout=30.0,
        )

        # Verify Jaeger captured the ENTIRE flash chain: inventory -> inventory-worker (Stream Link) -> order-worker!
        tr_flash = _wait_jaeger_trace(
            c,
            tid_flash,
            {"booktrade-inventory", "booktrade-inventory-worker", "booktrade-order-worker"},
        )
        flash_span_names = {sp["operationName"] for sp in tr_flash["spans"]}
        assert "flash.stream.reserve" in flash_span_names
        assert any("flash.stock_reserved" in name for name in flash_span_names)
        assert any("flash.order_created" in name for name in flash_span_names)
        assert flash_req_uid in json.dumps(tr_flash)
        print(
            f"\n[M5-T2 JAEGER EVIDENCE] ordinary_order={tid_order} (spans={len(tr_order['spans'])}) | "
            f"payment_pivot={tid_pay} (spans={len(tr_pay['spans'])}) | "
            f"cancel_comp={tid_cancel} (spans={len(tr_cancel['spans'])}) | "
            f"flash_order={tid_flash} (spans={len(tr_flash['spans'])})"
        )

        # ------------------------------------------------------------------
        # Prometheus Targets, Low-Cardinality Metric Audit & Alert Rules
        # ------------------------------------------------------------------
        # Wait briefly for a fresh 5s Prometheus scrape cycle after our traffic.
        time.sleep(6.0)
        targets = c.get(f"{PROM_URL}/api/v1/targets").json()["data"]["activeTargets"]
        up_jobs = {t["labels"]["job"] for t in targets if t["health"] == "up"}
        expected_jobs = {
            "bt3-auth-api",
            "bt3-catalog-api",
            "bt3-inventory-api",
            "bt3-order-api",
            "bt3-auth-worker-celery",
            "bt3-auth-worker-probe",
            "bt3-catalog-worker",
            "bt3-inventory-worker",
            "bt3-order-worker",
        }
        assert expected_jobs.issubset(up_jobs), f"Missing UP Prometheus targets: {expected_jobs - up_jobs}"

        for metric_query in (
            "bt3_http_request_seconds_count",
            "bt3_circuit_breaker_state",
            "bt3_outbox_pending",
            "bt3_rabbitmq_queue_messages",
            "bt3_rabbitmq_dlq_messages",
            "bt3_orders_created_total",
            "bt3_order_e2e_seconds_count",
            "bt3_inventory_conservation_discrepancies",
        ):
            res = c.get(f"{PROM_URL}/api/v1/query", params={"query": metric_query}).json()
            assert res["status"] == "success" and len(res["data"]["result"]) > 0, f"Empty metric {metric_query}"
            for series in res["data"]["result"]:
                metric_labels = series["metric"]
                assert FORBIDDEN_PROM_LABELS.isdisjoint(metric_labels.keys()), f"High-cardinality label in {metric_labels}"
                for val in metric_labels.values():
                    assert not UUID_RE.search(str(val)), f"UUID leaked into Prometheus label value: {metric_labels}"

        rules = c.get(f"{PROM_URL}/api/v1/rules").json()["data"]["groups"]
        all_rules = {r["name"]: r for g in rules for r in g["rules"]}
        assert "BT3RabbitMQDLQNonEmpty" in all_rules and all_rules["BT3RabbitMQDLQNonEmpty"]["state"] != "firing"
        assert "BT3SagaBlocked" in all_rules and all_rules["BT3SagaBlocked"]["state"] != "firing"
        assert (
            "BT3InventoryConservationMismatch" in all_rules
            and all_rules["BT3InventoryConservationMismatch"]["state"] != "firing"
        )

        # ------------------------------------------------------------------
        # Grafana Datasources & Provisioned Dashboard
        # ------------------------------------------------------------------
        ds = c.get(f"{GRAFANA_URL}/api/datasources").json()
        ds_uids = {d["uid"] for d in ds}
        assert {"bt3-prometheus", "bt3-jaeger"}.issubset(ds_uids)
        dash = c.get(f"{GRAFANA_URL}/api/dashboards/uid/booktrade-bt3-ops").json()
        assert dash["dashboard"]["title"] == "BookTrade BT3 Microservices Operations"
        assert len(dash["dashboard"]["panels"]) >= 10

        # ------------------------------------------------------------------
        # Observability Failure Isolation (Fail-Open): Stop OTel Collector & Jaeger
        # ------------------------------------------------------------------
        _wsl("docker", "stop", "booktrade-bt3-otel-collector-1", "booktrade-bt3-jaeger-1", timeout=30.0)
        try:
            t0 = time.perf_counter()
            r_failopen = c.post(
                f"{GATEWAY_URL}/api/v1/orders/",
                headers={**buyer_h, "Idempotency-Key": f"m5-failopen-{uuid4().hex[:8]}"},
                json={"listing_uid": listing_uid, "quantity": 1},
            )
            elapsed = time.perf_counter() - t0
            assert r_failopen.status_code == 201, r_failopen.text
            assert elapsed < 3.0, f"Core order creation slowed down when OTel Collector was stopped ({elapsed:.2f}s)"
            ord3_uid = r_failopen.json()["uid"]
            r_can3 = c.post(f"{GATEWAY_URL}/api/v1/orders/{ord3_uid}/cancel", headers=buyer_h)
            assert r_can3.status_code == 200
            _wait_order_saga_settlement(ord3_uid, "RELEASED", timeout=20.0)
        finally:
            _wsl("docker", "start", "booktrade-bt3-jaeger-1", "booktrade-bt3-otel-collector-1", timeout=30.0)
