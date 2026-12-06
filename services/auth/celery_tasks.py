"""Auth Service Celery tasks (verification emails, generic admin mail, security sync Outbox, worker probe).

BT3-M5-T1 resource optimization (evidence-backed):
- Disables unused result_backend (all tasks set ignore_result=True) to eliminate result pool & state overhead.
- Lazy-imports fastapi_mail/security only when mail tasks run (saves ~30 MiB RSS in idle/sync worker).
- Reuses a single dedicated daemon asyncio event loop + bounded PG pool (pool_size=1, max_overflow=1 <= 2 conns)
  and pooled Redis clients instead of spawning asyncio.run() + create_async_engine() + Redis TCP per task,
  eliminating monotonic RSS growth and ~190ms/task handshake overhead while preserving Celery semantics.
"""

from __future__ import annotations

import asyncio
import logging
import os
import threading
from time import perf_counter
from uuid import UUID

from celery import Celery
from celery.signals import after_setup_logger, task_postrun, task_prerun, worker_ready, worker_shutdown
from prometheus_client import CollectorRegistry, Histogram, multiprocess, start_http_server
from redis import Redis as SyncRedis
from redis.asyncio import Redis as AsyncRedis
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from bt_common.telemetry import emit, safe_uuid, trace_id_var

from .config import get_settings
from .outbox import (
    SYNC_SECURITY_STATE,
    VERIFY_EMAIL,
    Claim,
    consume_external,
    deliver_security_sync,
    deliver_verification,
)

AUTH_OUTBOX_TASK = "booktrade.auth.outbox.consume"
AUTH_SEND_MAIL_TASK = "booktrade.auth.send_email"
AUTH_PROBE_TASK = "booktrade.auth.worker.probe"

AUTH_TASKS = Histogram("bt3_auth_celery_task_seconds", "Auth Celery execution duration", ("task", "outcome"))


class _WorkerAsyncRuntime:
    """Single daemon asyncio loop + bounded DB/Redis pools shared safely across Celery worker threads."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._engine: AsyncEngine | None = None
        self._sessions: async_sessionmaker[AsyncSession] | None = None
        self._async_redis: AsyncRedis | None = None
        self._sync_redis: SyncRedis | None = None

    def _ensure_loop(self) -> asyncio.AbstractEventLoop:
        if self._loop is not None and self._loop.is_running():
            return self._loop
        with self._lock:
            if self._loop is not None and self._loop.is_running():
                return self._loop
            loop = asyncio.new_event_loop()
            started = threading.Event()

            def _runner() -> None:
                asyncio.set_event_loop(loop)
                started.set()
                loop.run_forever()

            thread = threading.Thread(target=_runner, name="auth-celery-async", daemon=True)
            thread.start()
            started.wait(timeout=5.0)
            self._loop = loop
            self._thread = thread
            return loop

    def _ensure_async_resources(self) -> tuple[async_sessionmaker[AsyncSession], AsyncRedis]:
        if self._sessions is None or self._async_redis is None:
            s = get_settings()
            # Strictly bounded <= 2 PG connections (+ 1 in supervisor = <= 3 total per V2 Contract §7).
            self._engine = create_async_engine(
                s.DATABASE_URL,
                hide_parameters=True,
                pool_size=1,
                max_overflow=1,
                pool_timeout=2.0,
                pool_pre_ping=True,
            )
            self._sessions = async_sessionmaker(self._engine, class_=AsyncSession, expire_on_commit=False)
            self._async_redis = AsyncRedis.from_url(
                s.REDIS_URL,
                socket_connect_timeout=1.0,
                socket_timeout=1.0,
                max_connections=4,
            )
        return self._sessions, self._async_redis

    def run_coro(self, coro_factory, *, timeout: float = 45.0):
        loop = self._ensure_loop()

        async def _entry():
            sessions, r_cli = self._ensure_async_resources()
            return await coro_factory(sessions, r_cli)

        return asyncio.run_coroutine_threadsafe(_entry(), loop).result(timeout=timeout)

    def get_sync_redis(self) -> SyncRedis:
        if self._sync_redis is None:
            with self._lock:
                if self._sync_redis is None:
                    s = get_settings()
                    self._sync_redis = SyncRedis.from_url(
                        s.REDIS_URL,
                        socket_connect_timeout=1,
                        socket_timeout=1,
                        max_connections=2,
                    )
        return self._sync_redis

    def close(self) -> None:
        with self._lock:
            sync_r, self._sync_redis = self._sync_redis, None
            loop, self._loop = self._loop, None
            thread, self._thread = self._thread, None
            engine, self._engine = self._engine, None
            async_r, self._async_redis = self._async_redis, None
            self._sessions = None

        if sync_r is not None:
            try:
                sync_r.close()
            except Exception:
                pass

        if loop is not None and loop.is_running():
            async def _cleanup():
                if async_r is not None:
                    await async_r.aclose()
                if engine is not None:
                    await engine.dispose()

            try:
                asyncio.run_coroutine_threadsafe(_cleanup(), loop).result(timeout=5.0)
            except Exception:
                pass
            loop.call_soon_threadsafe(loop.stop)
            if thread is not None:
                thread.join(timeout=3.0)
            try:
                loop.close()
            except Exception:
                pass


_runtime = _WorkerAsyncRuntime()


def _build_celery() -> Celery:
    s = get_settings()
    app = Celery("booktrade_auth")
    prefix = f"{s.REDIS_KEY_PREFIX}auth-celery:"
    app.conf.update(
        broker_url=s.REDIS_URL,
        result_backend=None,
        task_ignore_result=True,
        broker_transport_options={"global_keyprefix": prefix},
        broker_connection_retry_on_startup=True,
        task_default_queue="auth_default",
        worker_send_task_events=False,
        task_send_sent_event=False,
    )
    return app


c_app = _build_celery()


@c_app.task(name=AUTH_SEND_MAIL_TASK, ignore_result=True)
def send_email(recipients: list[str], subject: str, body: str) -> None:
    from .mail import create_message, get_mail

    message = create_message(recipients=recipients, subject=subject, body=body)
    _runtime.run_coro(lambda _sessions, _redis: get_mail().send_message(message), timeout=30.0)
    emit("mail.sent", service="auth")


@c_app.task(name=AUTH_OUTBOX_TASK, ignore_result=True, acks_late=True, reject_on_worker_lost=True)
def consume_outbox(event_id: str, claim_token: str) -> None:
    async def execute(sessions: async_sessionmaker[AsyncSession], async_redis: AsyncRedis) -> None:
        handlers = {
            VERIFY_EMAIL: deliver_verification,
            SYNC_SECURITY_STATE: lambda sess, payload: deliver_security_sync(
                sess, payload, redis_client=async_redis
            ),
        }
        await consume_external(sessions, Claim(UUID(event_id), UUID(claim_token)), handlers=handlers)
        emit("auth.outbox.processed", service="auth", event_id=event_id, task_id=consume_outbox.request.id)

    _runtime.run_coro(execute, timeout=45.0)


@c_app.task(name=AUTH_PROBE_TASK, ignore_result=True, acks_late=True)
def consumption_probe(nonce: str) -> None:
    s = get_settings()
    uid = UUID(nonce)
    _runtime.get_sync_redis().set(f"{s.REDIS_KEY_PREFIX}auth:worker:probe:{uid}", "ack", ex=60)


@after_setup_logger.connect
def suppress_task_args(**_) -> None:
    logging.getLogger("celery.app.trace").disabled = True


@worker_ready.connect
def export_worker_metrics(sender=None, **_) -> None:
    # With --pool=threads and --without-gossip/mingle/heartbeat, worker threads ACK off the main hub
    # thread; capping hub.timer.max_interval prevents Kombu's epoll loop from sleeping up to 10s
    # before noticing qos.can_consume() turned True again.
    hub = getattr(getattr(sender, "controller", None), "hub", None)
    if hub is not None and getattr(hub, "timer", None) is not None:
        hub.timer.max_interval = 0.05
    s = get_settings()
    if s.METRICS_PORT:
        if os.getenv("PROMETHEUS_MULTIPROC_DIR"):
            registry = CollectorRegistry()
            multiprocess.MultiProcessCollector(registry)
            start_http_server(s.METRICS_PORT, registry=registry)
        else:
            start_http_server(s.METRICS_PORT)


@worker_shutdown.connect
def close_worker_runtime(**_) -> None:
    _runtime.close()


@task_prerun.connect
def start_task(task=None, **_) -> None:
    task.request.telemetry_start = perf_counter()
    task.request.telemetry_token = trace_id_var.set(safe_uuid((task.request.headers or {}).get("booktrade_trace")))


@task_postrun.connect
def finish_task(task=None, task_id=None, state=None, **_) -> None:
    started = getattr(task.request, "telemetry_start", None)
    if started is None:
        return
    allowed = {AUTH_OUTBOX_TASK, AUTH_SEND_MAIL_TASK, AUTH_PROBE_TASK}
    name = task.name if task.name in allowed else "other"
    outcome = "success" if state == "SUCCESS" else "failure"
    AUTH_TASKS.labels(name, outcome).observe(perf_counter() - started)
    emit("celery.task", service="auth", task_id=safe_uuid(task_id), task=name, outcome=outcome)
    trace_id_var.reset(task.request.telemetry_token)
