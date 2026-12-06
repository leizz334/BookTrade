"""Lightweight single-process asyncio worker for Catalog Service.

Coalesces two periodic jobs into one small event loop (144 MiB / <=3 PG conns):
1. Local cache invalidation Outbox retries (books.detail.invalidate).
2. Crash recovery for books stuck in lifecycle_status = 'DELETING'.
"""

from __future__ import annotations

import asyncio
import logging
import signal

from prometheus_client import CollectorRegistry, Gauge, start_http_server
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from bt_common.http_client import BARRIER_RPC_TIMEOUT, InternalHTTPClient
from bt_common.messaging import RabbitMQOutboxRelay, RabbitMQPublisher
from bt_common.resilience import BulkheadConfig, CircuitBreakerConfig
from bt_common.telemetry import emit

from .config import get_settings
from .models import CatalogOutboxEvent
from .outbox import process_one_invalidation
from .service import BookService

logger = logging.getLogger("booktrade.catalog.worker")


def _shutdown_event() -> asyncio.Event:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass
    return stop


async def _wait_or_stop(stop: asyncio.Event, seconds: float) -> None:
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except TimeoutError:
        pass


async def run_worker() -> None:
    s = get_settings()
    stop = _shutdown_event()
    engine = create_async_engine(
        s.DATABASE_URL,
        hide_parameters=True,
        pool_size=2,
        max_overflow=1,
        pool_timeout=2.0,
    )
    sessions = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    trade_client = InternalHTTPClient(
        caller_service="catalog",
        target_service="inventory",
        base_url=s.TRADE_INTERNAL_BASE_URL,
        internal_secret=lambda: get_settings().INTERNAL_SERVICE_SECRET,
        timeout=BARRIER_RPC_TIMEOUT,
        max_connections=6,
        max_keepalive_connections=3,
        circuit_breaker=CircuitBreakerConfig(failure_threshold=5, recovery_timeout=10.0, half_open_max_calls=2, success_threshold=2),
        bulkhead=BulkheadConfig(max_concurrent=4, acquire_timeout=0.05),
    )
    book_service = BookService()
    rmq_publisher = RabbitMQPublisher(s.RABBITMQ_URL) if s.RABBITMQ_URL else None
    rmq_relay = (
        RabbitMQOutboxRelay(sessions, CatalogOutboxEvent, rmq_publisher, service_name="catalog")
        if rmq_publisher is not None
        else None
    )

    registry = CollectorRegistry()
    alive = Gauge("bt3_catalog_worker_alive", "1 when Catalog asyncio worker loop is running", registry=registry)
    alive.set(1)
    if s.METRICS_PORT:
        start_http_server(s.METRICS_PORT, registry=registry)

    try:
        emit("catalog.worker.started", service="catalog")
        while not stop.is_set():
            did_work = False
            try:
                if await process_one_invalidation(sessions):
                    did_work = True
                if rmq_relay is not None and await rmq_relay.process_one():
                    did_work = True
                recovery = await book_service.recover_stuck_deleting_books(sessions, trade_client)
                if recovery["deleted"] or recovery["reverted"]:
                    emit("catalog.worker.recovery", service="catalog", **recovery)
            except (SQLAlchemyError, OSError) as err:
                logger.warning("Catalog worker pass failed: %s", type(err).__name__)
            if not did_work:
                await _wait_or_stop(stop, min(0.5, s.WORKER_POLL_INTERVAL_SECONDS))
    finally:
        emit("catalog.worker.stopping", service="catalog")
        alive.set(0)
        if rmq_publisher is not None:
            await rmq_publisher.close()
        await trade_client.aclose()
        await engine.dispose()
        emit("catalog.worker.stopped", service="catalog")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(run_worker())
