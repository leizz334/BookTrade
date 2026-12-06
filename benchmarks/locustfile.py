"""Locust workloads for the guarded BookTrade performance server."""

import csv
import hmac
from hashlib import sha256
import json
from itertools import count
from os import environ
from uuid import uuid4

import gevent
from gevent.event import Event
from locust import FastHttpUser, constant, events, task
from locust.exception import StopUser
from locust.stats import PERCENTILES_TO_REPORT, StatsCSV

from benchmarks.load_contracts import request_result, verify_host


DATA = json.loads(environ["BOOKTRADE_BENCH_DATA"])
API = "/api/v1"
serial = count()
barrier = Event()
ready = finished = 0


@events.test_start.add_listener
def ensure_target(environment, **kwargs):
    verify_host(environment.host)
    if environment.host != DATA["host"]:
        raise RuntimeError("Unexpected benchmark target")


@events.test_stop.add_listener
def save_final_snapshot(environment, **kwargs):
    prefix = environment.parsed_options.csv_prefix
    with open(f"{prefix}_final.csv", "w", newline="", encoding="utf-8") as handle:
        StatsCSV(environment, PERCENTILES_TO_REPORT).requests_csv(csv.writer(handle))


class BenchmarkUser(FastHttpUser):
    abstract = True
    wait_time = constant(0.02)

    def hit(self, method, path, operation, *, body=None, extra=None):
        headers = {"X-Benchmark-Run": DATA["guard"], "X-Benchmark-Profile": operation}
        headers.update(extra or {})
        with self.client.request(
            method, f"{API}{path}", json=body, headers=headers, name=operation, catch_response=True,
        ) as response:
            status = response.status_code
            error_code = None
            if status >= 400:
                try:
                    error_code = response.json().get("error_code")
                except (ValueError, AttributeError):
                    pass
            metric = request_result(operation, status, error_code)
            if metric is None:
                response.failure(f"unexpected HTTP status {status}")
            else:
                response.request_meta["name"] = metric
                response.success()


class BrowseUser(BenchmarkUser):
    @task
    def browse(self):
        self.hit("GET", "/books/?page_size=20", "catalog")
        self.hit("GET", f"/books/{DATA['books'][0]}", "detail-hot")
        self.hit("GET", f"/books/{DATA['books'][1 + next(serial) % 31]}", "detail-cold")
        self.hit("GET", f"/listings/{DATA['listings']['browse']}", "listing")


class HotUser(BenchmarkUser):
    @task
    def detail(self):
        self.hit("GET", f"/books/{DATA['books'][0]}", "detail-hot")


class BypassUser(BenchmarkUser):
    @task
    def detail(self):
        self.hit("GET", f"/books/{DATA['books'][0]}", "detail-bypass")


class LoginUser(BenchmarkUser):
    @task
    def login(self):
        index = next(serial)
        self.hit(
            "POST", "/auth/login", "login",
            body={"email": DATA["logins"][index % len(DATA["logins"])], "password": DATA["password"]},
            extra={"X-Forwarded-For": f"192.0.2.{1 + index % 250}"},
        )


class BatchUser(BenchmarkUser):
    abstract = True

    @task
    def one_request(self):
        global ready, finished
        ready += 1
        if ready == DATA["contenders"]:
            barrier.set()
        if not barrier.wait(timeout=15):
            raise RuntimeError("Locust did not spawn all contenders")
        self.contend()
        finished += 1
        if finished == DATA["contenders"]:
            gevent.spawn_later(0.25, self.environment.runner.quit)
        raise StopUser()

    def contend(self):
        raise NotImplementedError


class PlaceUser(BatchUser):
    def contend(self):
        self.hit(
            "POST", "/orders/", "place",
            body={"listing_uid": DATA["listings"]["race"], "quantity": 1},
            extra={"Idempotency-Key": f"load-race-{next(serial)}", "Authorization": DATA["buyer"]},
        )


class DuplicateUser(BatchUser):
    def contend(self):
        self.hit(
            "POST", "/orders/", "duplicate",
            body={"listing_uid": DATA["listings"]["idempotency"], "quantity": 2},
            extra={"Idempotency-Key": "load-duplicate", "Authorization": DATA["buyer"]},
        )


class CancelUser(BatchUser):
    def contend(self):
        self.hit(
            "POST", f"/orders/{DATA['cancel_order']}/cancel", "cancel",
            extra={"Authorization": DATA["buyer"]},
        )


class DetailRaceUser(BatchUser):
    def contend(self):
        self.hit("GET", f"/books/{DATA['books'][0]}", DATA["profile"])


class ReleaseReadUser(BenchmarkUser):
    @task
    def detail(self):
        self.hit("GET", f"/books/{DATA['books'][0]}", DATA["profile"])


class TopologyReadUser(BenchmarkUser):
    # Matched closed-loop demand under the same configured Nginx ingress ceiling.
    wait_time = constant(0.2)

    @task
    def detail(self):
        self.hit("GET", f"/books/{DATA['books'][0]}", "detail-hot")


class MixedArchUser(BenchmarkUser):
    """E1: Matched mixed storefront + authenticated read workload (40% catalog, 30% hot detail, 20% market, 10% /auth/me)."""

    wait_time = constant(0.01)

    @task(4)
    def catalog_page(self):
        self.hit("GET", "/books/?page_size=20", "catalog")

    @task(3)
    def hot_detail(self):
        self.hit("GET", f"/books/{DATA['books'][0]}", "detail-hot")

    @task(2)
    def market_list(self):
        self.hit("GET", "/listings/?in_stock=true&page_size=20", "market")

    @task(1)
    def auth_me(self):
        tokens = DATA["tokens"]
        tok = tokens[next(serial) % len(tokens)]
        self.hit("GET", "/auth/me", "me", extra={"Authorization": f"Bearer {tok}"})


class PGDirectReadUser(BenchmarkUser):
    """E2: Monotonic distinct book reads against uncached PostgreSQL rows."""

    wait_time = constant(0.01)

    @task
    def cold_detail(self):
        books = DATA["books"]
        idx = next(serial) % len(books)
        self.hit("GET", f"/books/{books[idx]}", DATA.get("profile", "detail-cold"))


class HotspotCatalogUser(BenchmarkUser):
    """E5a: Read-hotspot workload stressing Catalog Service (50% paginated search/list, 50% cached/warm detail)."""

    wait_time = constant(0.005)

    @task(1)
    def catalog_list(self):
        p = 1 + (next(serial) % 10)
        self.hit("GET", f"/books/?page={p}&page_size=20", "catalog")

    @task(1)
    def warm_detail(self):
        books = DATA["books"]
        self.hit("GET", f"/books/{books[next(serial) % min(20, len(books))]}", "detail-hot")


class SustainedTradeUser(BenchmarkUser):
    """E3a & E5b: Sustained ordinary order creation + HMAC-signed simulated payment (ample stock)."""

    wait_time = constant(0.01)

    @task
    def create_and_pay(self):
        idx = next(serial)
        tokens = DATA["tokens"]
        listings = DATA["trade_listings"]
        tok = tokens[idx % len(tokens)]
        listing_uid = listings[idx % len(listings)]
        idem_key = f"bench-ord-{DATA['guard']}-{idx}"
        headers = {"Authorization": f"Bearer {tok}", "Idempotency-Key": idem_key}
        with self.client.post(
            f"{API}/orders/",
            json={"listing_uid": listing_uid, "quantity": 1},
            headers=headers,
            name="order-create",
            catch_response=True,
        ) as resp:
            if resp.status_code not in (201, 202):
                resp.failure(f"order-create HTTP {resp.status_code}")
                return
            resp.request_meta["name"] = f"order-create {resp.status_code}"
            resp.success()
            if resp.status_code != 201 or not DATA.get("pay_orders", True):
                return
            ord_json = resp.json()
            order_uid = ord_json["uid"]
            amount = ord_json["item"]["total_cents"]

        txn_id = f"bench-txn-{uuid4().hex[:16]}"
        sig = hmac.new(
            DATA["payment_secret"].encode("utf-8"),
            f"{order_uid}:{txn_id}:{amount}".encode("utf-8"),
            sha256,
        ).hexdigest()
        with self.client.post(
            f"{API}/orders/payments/simulated",
            json={"order_uid": order_uid, "txn_id": txn_id, "amount_cents": amount},
            headers={"X-Simulated-Payment-Signature": sig},
            name="order-pay",
            catch_response=True,
        ) as pay_resp:
            if pay_resp.status_code != 200:
                pay_resp.failure(f"order-pay HTTP {pay_resp.status_code}")
            else:
                pay_resp.request_meta["name"] = "order-pay 200"
                pay_resp.success()

