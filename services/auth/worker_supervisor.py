"""Auth Worker Supervisor: preserves Celery consumption probe + Auth Outbox Relay in one container."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import logging
import os
import signal
import sys
from uuid import uuid4

from kombu.exceptions import OperationalError
from prometheus_client import CollectorRegistry, Counter, Gauge, start_http_server
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from bt_common.messaging import RabbitMQOutboxRelay, RabbitMQPublisher
from bt_common.telemetry import emit

from .celery_tasks import c_app, consume_outbox, consumption_probe
from .config import get_settings
from .models import AuthOutboxEvent
from .outbox import Claim, claim_next_local, record_publish

logger = logging.getLogger("booktrade.auth.worker")
PROBE_PORT = 9102
PROBE_INTERVAL = 3
PROBE_DEADLINE = 5
MAX_AUTORESTARTS = 2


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


def _publish_probe(nonce: str) -> None:
    options = {**c_app.conf.broker_transport_options, "socket_connect_timeout": 1, "socket_timeout": 1}
    with c_app.connection_for_write(transport_options=options) as connection:
        consumption_probe.apply_async(
            (nonce,),
            expires=PROBE_DEADLINE,
            task_id=nonce,
            connection=connection,
            retry=False,
            ignore_result=True,
        )


def _publish_outbox(claim: Claim) -> None:
    options = {**c_app.conf.broker_transport_options, "socket_connect_timeout": 2, "socket_timeout": 4}
    with c_app.connection_for_write(transport_options=options) as connection:
        consume_outbox.apply_async(
            (str(claim.event_id), str(claim.token)),
            connection=connection,
            retry=False,
            ignore_result=True,
            headers={"booktrade_trace": str(claim.trace_id)} if claim.trace_id else None,
        )


async def probe(redis: Redis, stop: asyncio.Event, recovery: Recovery) -> int:
    s = get_settings()
    nonce = str(uuid4())
    try:
        async with asyncio.timeout(3):
            server = await redis.info("server")
            recovery.observe_epoch(server["run_id"])
            await asyncio.to_thread(_publish_probe, nonce)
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


async def outbox_relay_loop(stop: asyncio.Event) -> None:
    s = get_settings()
    engine = create_async_engine(s.DATABASE_URL, hide_parameters=True, pool_size=1, max_overflow=0, pool_timeout=2)
    sessions = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    rmq_publisher = RabbitMQPublisher(s.RABBITMQ_URL) if s.RABBITMQ_URL else None
    rmq_relay = (
        RabbitMQOutboxRelay(sessions, AuthOutboxEvent, rmq_publisher, service_name="auth")
        if rmq_publisher is not None
        else None
    )
    try:
        while not stop.is_set():
            did_work = False
            try:
                claim = await claim_next_local(sessions)
                if claim is not None:
                    did_work = True
                    try:
                        await asyncio.to_thread(_publish_outbox, claim)
                    except (OperationalError, RedisError, OSError):
                        await record_publish(sessions, claim, published=False)
                    else:
                        await record_publish(sessions, claim, published=True)
                if rmq_relay is not None and await rmq_relay.process_one():
                    did_work = True
            except (SQLAlchemyError, OSError) as err:
                logger.warning("Auth outbox relay pass failed: %s", type(err).__name__)
            if not did_work:
                await wait_or_stop(stop, 0.5)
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
        "--prefetch-multiplier=1",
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
    stop = shutdown_event()
    registry = CollectorRegistry()
    health = Gauge(
        "booktrade_worker_consumption_state",
        "1 consumed fresh probe; 0 stale; -1 broker unavailable",
        registry=registry,
    )
    restarted = Counter("booktrade_worker_autorestarts_total", "Bounded worker process restarts", registry=registry)
    health.set(-1)
    start_http_server(PROBE_PORT, registry=registry)
    recovery = Recovery()
    child = await start_worker()
    relay_task = asyncio.create_task(outbox_relay_loop(stop))
    prior = None
    try:
        async with Redis.from_url(s.REDIS_URL, socket_connect_timeout=1, socket_timeout=1) as redis:
            while not stop.is_set():
                state = await probe(redis, stop, recovery)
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
        stop.set()
        relay_task.cancel()
        try:
            await relay_task
        except asyncio.CancelledError:
            pass
        await stop_worker(child)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
