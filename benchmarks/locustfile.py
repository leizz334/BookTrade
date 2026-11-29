"""Locust workloads for the guarded BookTrade performance server."""

import csv
import json
from itertools import count
from os import environ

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
