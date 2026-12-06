"""Auth Worker Supervisor: preserves Celery consumption probe + Auth Outbox Relay in one container.

BT3-M5-T1 resource & graceful shutdown governance:
- Decoupled from services.auth.celery_tasks / fastapi / mail / crypto imports (producer-only Celery client
  reusing a persistent Kombu connection instead of opening a fresh TCP connection every 3s probe).
- Spawns Celery with --without-gossip --without-mingle --without-heartbeat to cut unnecessary threads/buffers.
- Graceful SIGTERM drain waits up to 10s for in-flight outbox claim/publish before terminating Celery cleanly.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import logging
import os
import signal
import sys
import threading
import time
from uuid import uuid4

from celery import Celery
from kombu.exceptions import OperationalError
from prometheus_client import Counter, Gauge, start_http_server
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from bt_common.messaging import RabbitMQOutboxRelay, RabbitMQPublisher, scan_outbox_backlog
from bt_common.telemetry import emit
from bt_common.tracing import init_tracing, shutdown_tracing

from .config import get_settings
from .models import AuthOutboxEvent
from .outbox import claim_next_local, record_publish

logger = logging.getLogger("booktrade.auth.worker")
AUTH_OUTBOX_TASK = "booktrade.auth.outbox.consume"
AUTH_PROBE_TASK = "booktrade.auth.worker.probe"
PROBE_PORT = 9102
PROBE_INTERVAL = 3
PROBE_DEADLINE = 5
MAX_AUTORESTARTS = 2


class _CeleryProducer:
    """Lightweight producer-only Celery/Kombu wrapper reusing a single pooled Redis connection."""

    def __init__(self) -> None:
        s = get_settings()
        prefix = f"{s.REDIS_KEY_PREFIX}auth-celery:"
        self._app = Celery("booktrade_auth")
        self._app.conf.update(
            broker_url=s.REDIS_URL,
            result_backend=None,
            task_ignore_result=True,
            broker_transport_options={
                "global_keyprefix": prefix,
                "socket_connect_timeout": 2,
                "socket_timeout": 3,
            },
            task_default_queue="auth_default",
        )
        self._lock = threading.Lock()
        self._conn = None

    def _get_conn(self):
        if self._conn is None or not self._conn.connected:
            self._close_conn()
            self._conn = self._app.connection_for_write()
            self._conn.ensure_connection(max_retries=1, timeout=2)
        return self._conn

    def _close_conn(self) -> None:
        conn, self._conn = self._conn, None
        if conn is not None:
            try:
                conn.release()
            except Exception:
                pass

    def send(
        self,
        task_name: str,
        args: tuple,
        *,
        task_id: str | None = None,
        expires: int | None = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        with self._lock:
            try:
                conn = self._get_conn()
                self._app.send_task(
                    task_name,
                    args=args,
                    queue="auth_default",
                    task_id=task_id,
                    expires=expires,
                    connection=conn,
                    retry=False,
                    ignore_result=True,
                    headers=headers,
                )
            except Exception:
                self._close_conn()
                raise

    def close(self) -> None:
        with self._lock:
            self._close_conn()


@dataclass
class Recovery:
    epoch: str | None = None
    changed: bool = False
    misses: int = 0
    restarts: int = 0

    def observe_epoch(self, epoch: str) -> None:
        if self.epoch is not None and self.epoch != epoch:
            self.changed = True
            self.misses = 0
        self.epoch = epoch

    def result(self, state: int, *, child_exited: bool = False) -> bool:
        if state == 1:
            self.changed = False
        self.misses = self.misses + 1 if state == 0 else 0
        return self.restarts < MAX_AUTORESTARTS and state != -1 and (
            child_exited or (self.changed and self.misses >= 2)
        )

    def restarted(self) -> None:
        self.restarts += 1
        self.misses = 0


def shutdown_event() -> asyncio.Event:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass
    return stop


async def wait_or_stop(stop: asyncio.Event, seconds: float) -> None:
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except TimeoutError:
        pass


async def probe(redis: Redis, producer: _CeleryProducer, stop: asyncio.Event, recovery: Recovery) -> int:
    s = get_settings()
    nonce = str(uuid4())
    try:
        async with asyncio.timeout(3):
            server = await redis.info("server")
            recovery.observe_epoch(server["run_id"])
            await asyncio.to_thread(
                producer.send,
                AUTH_PROBE_TASK,
                (nonce,),
                task_id=nonce,
                expires=PROBE_DEADLINE,
            )
    except (RedisError, OperationalError, OSError, TimeoutError):
        return -1
    try:
        async with asyncio.timeout(PROBE_DEADLINE):
            while not stop.is_set():
                if await redis.get(f"{s.REDIS_KEY_PREFIX}auth:worker:probe:{nonce}") == b"ack":
                    return 1
                await wait_or_stop(stop, 0.25)
    except TimeoutError:
        try:
            async with asyncio.timeout(1):
                await redis.ping()
        except (RedisError, OSError, TimeoutError):
            return -1
    except (RedisError, OSError):
        return -1
    return 0


async def outbox_relay_loop(producer: _CeleryProducer, stop: asyncio.Event) -> None:
    s = get_settings()
    engine = create_async_engine(
        s.DATABASE_URL,
        hide_parameters=True,
        pool_pre_ping=True,
        pool_size=1,
        max_overflow=0,
        pool_timeout=2,
    )
    sessions = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    rmq_publisher = RabbitMQPublisher(s.RABBITMQ_URL) if s.RABBITMQ_URL else None
    rmq_relay = (
        RabbitMQOutboxRelay(sessions, AuthOutboxEvent, rmq_publisher, service_name="auth")
        if rmq_publisher is not None
        else None
    )
    last_backlog_scan = 0.0
    try:
        while not stop.is_set():
            did_work = False
            try:
                claim = await claim_next_local(sessions)
                if claim is not None:
                    did_work = True
                    headers = {"booktrade_trace": str(claim.trace_id)} if claim.trace_id else None
                    try:
                        await asyncio.to_thread(
                            producer.send,
                            AUTH_OUTBOX_TASK,
                            (str(claim.event_id), str(claim.token)),
                            headers=headers,
                        )
                    except (OperationalError, RedisError, OSError):
                        await record_publish(sessions, claim, published=False)
                    else:
                        await record_publish(sessions, claim, published=True)
                if rmq_relay is not None and not stop.is_set() and await rmq_relay.process_one():
                    did_work = True
                now = time.monotonic()
                if now - last_backlog_scan >= 10.0:
                    last_backlog_scan = now
                    await scan_outbox_backlog(sessions, AuthOutboxEvent, service_name="auth")
            except asyncio.CancelledError:
                raise
            except Exception as err:
                logger.warning("Auth outbox relay pass failed: %s", type(err).__name__)
            if not did_work:
                await wait_or_stop(stop, 0.25)
    finally:
        if rmq_publisher is not None:
            await rmq_publisher.close()
        await engine.dispose()


async def start_worker():
    return await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "celery",
        "-A",
        "services.auth.celery_tasks.c_app",
        "worker",
        "-Q",
        "auth_default",
        "--pool=threads",
        "--loglevel=INFO",
        "--concurrency=2",
        "--prefetch-multiplier=4",
        "--without-gossip",
        "--without-mingle",
        "--without-heartbeat",
        start_new_session=True,
        env=dict(os.environ),
    )


async def stop_worker(child) -> None:
    if child.returncode is not None:
        return
    try:
        child.terminate()
    except ProcessLookupError:
        return
    try:
        await asyncio.wait_for(child.wait(), 15)
    except TimeoutError:
        try:
            os.killpg(child.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        await child.wait()


async def main() -> None:
    s = get_settings()
    init_tracing("auth-worker")
    stop = shutdown_event()
    health = Gauge(
        "booktrade_worker_consumption_state",
        "1 consumed fresh probe; 0 stale; -1 broker unavailable",
    )
    restarted = Counter("booktrade_worker_autorestarts_total", "Bounded worker process restarts")
    health.set(-1)
    start_http_server(PROBE_PORT)
    producer = _CeleryProducer()
    recovery = Recovery()
    child = await start_worker()
    relay_task = asyncio.create_task(outbox_relay_loop(producer, stop))
    prior = None
    try:
        async with Redis.from_url(s.REDIS_URL, socket_connect_timeout=1, socket_timeout=1) as redis:
            while not stop.is_set():
                state = await probe(redis, producer, stop, recovery)
                health.set(state)
                if state != prior:
                    emit("worker.probe", service="auth", state=state)
                    prior = state
                if not stop.is_set() and recovery.result(state, child_exited=child.returncode is not None):
                    emit(
                        "worker.autorestart",
                        service="auth",
                        attempt=recovery.restarts + 1,
                        reason="broker_epoch_changed" if recovery.changed else "process_exited",
                    )
                    await stop_worker(child)
                    if stop.is_set():
                        break
                    child = await start_worker()
                    recovery.restarted()
                    restarted.inc()
                await wait_or_stop(stop, PROBE_INTERVAL)
    finally:
        emit("auth.worker.stopping", service="auth")
        stop.set()
        done, pending = await asyncio.wait({relay_task}, timeout=10.0)
        if pending:
            relay_task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
        await asyncio.gather(*done, return_exceptions=True)
        await stop_worker(child)
        producer.close()
        shutdown_tracing()
        emit("auth.worker.stopped", service="auth", force_cancelled=len(pending))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
