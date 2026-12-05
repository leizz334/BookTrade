"""Lightweight single-process asyncio worker for Inventory Service (144 MiB / <=3 PG conns).

Coalesces four jobs into one asyncio event loop:
1. RabbitMQ TransactionalInboxConsumer on bt3.inventory.projections (book/user read projections).
2. RabbitMQ TransactionalInboxConsumer on bt3.inventory.commands (commit & release reservation).
3. RabbitMQOutboxRelay publishing inventory_db RABBITMQ replies (reservation_committed / released).
4. Periodic stale RESERVED reservation gauge scanner (alerting only; NEVER auto-releases!).
"""

from __future__ import annotations

import asyncio
import logging
import signal
import time

from prometheus_client import CollectorRegistry, Gauge, start_http_server
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from bt_common.messaging import (
    COMMANDS_EXCHANGE,
    EVENTS_EXCHANGE,
    INVENTORY_COMMANDS_DLQ,
    INVENTORY_COMMANDS_QUEUE,
    INVENTORY_COMMANDS_ROUTING_KEYS,
    INVENTORY_PROJECTIONS_DLQ,
    INVENTORY_PROJECTIONS_QUEUE,
    INVENTORY_PROJECTIONS_ROUTING_KEYS,
    RabbitMQOutboxRelay,
    RabbitMQPublisher,
    TransactionalInboxConsumer,
)
from bt_common.telemetry import emit

from .config import get_settings
from .models import InventoryInboxMessage, InventoryOutboxEvent
from .projections import handle_projection_envelope
from .reservations_service import handle_inventory_command, list_stale_reservations

logger = logging.getLogger("booktrade.inventory.worker")
INVENTORY_PROJECTION_CONSUMER = "inventory.projections"
INVENTORY_COMMANDS_CONSUMER = "inventory.commands"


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


async def _relay_and_audit_loop(
    sessions: async_sessionmaker[AsyncSession],
    rmq_relay: RabbitMQOutboxRelay | None,
    stale_gauge: Gauge,
    stop: asyncio.Event,
) -> None:
    s = get_settings()
    last_stale_scan = 0.0
    while not stop.is_set():
        did_work = False
        try:
            if rmq_relay is not None and await rmq_relay.drain(max_batch=50) > 0:
                did_work = True
            now = time.monotonic()
            if now - last_stale_scan >= 30.0:
                last_stale_scan = now
                async with sessions() as session:
                    stale = await list_stale_reservations(
                        session,
                        older_than_seconds=s.STALE_RESERVATION_THRESHOLD_SECONDS,
                        limit=200,
                    )
                stale_gauge.set(len(stale))
                if stale:
                    emit("inventory.reservations.stale_alert", service="inventory", count=len(stale))
        except (SQLAlchemyError, OSError) as err:
            logger.warning("Inventory relay/audit pass failed: %s", type(err).__name__)
        if not did_work:
            await _wait_or_stop(stop, s.WORKER_POLL_INTERVAL_SECONDS)


async def run_worker() -> None:
    s = get_settings()
    stop = _shutdown_event()
    engine = create_async_engine(
        s.DATABASE_URL,
        hide_parameters=True,
        pool_size=s.DB_POOL_SIZE,
        max_overflow=s.DB_MAX_OVERFLOW,
        pool_timeout=s.DB_POOL_TIMEOUT_SECONDS,
    )
    sessions = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    registry = CollectorRegistry()
    alive = Gauge("bt3_inventory_worker_alive", "1 when Inventory asyncio worker loop is running", registry=registry)
    stale_gauge = Gauge(
        "bt3_inventory_stale_reservations",
        "Count of RESERVED inventory reservations older than alert threshold",
        registry=registry,
    )
    alive.set(1)
    stale_gauge.set(0)
    if s.METRICS_PORT:
        start_http_server(s.METRICS_PORT, registry=registry)

    rmq_publisher = RabbitMQPublisher(s.RABBITMQ_URL) if s.RABBITMQ_URL else None
    rmq_relay = (
        RabbitMQOutboxRelay(sessions, InventoryOutboxEvent, rmq_publisher, service_name="inventory")
        if rmq_publisher is not None
        else None
    )

    tasks: list[asyncio.Task] = [asyncio.create_task(_relay_and_audit_loop(sessions, rmq_relay, stale_gauge, stop))]
    if s.RABBITMQ_URL:
        proj_consumer = TransactionalInboxConsumer(
            amqp_url=s.RABBITMQ_URL,
            queue_name=INVENTORY_PROJECTIONS_QUEUE,
            exchange_name=EVENTS_EXCHANGE,
            routing_keys=INVENTORY_PROJECTIONS_ROUTING_KEYS,
            dlq_name=INVENTORY_PROJECTIONS_DLQ,
            consumer_name=INVENTORY_PROJECTION_CONSUMER,
            sessions=sessions,
            inbox_model=InventoryInboxMessage,
            handler=handle_projection_envelope,
            service_name="inventory",
        )
        cmd_consumer = TransactionalInboxConsumer(
            amqp_url=s.RABBITMQ_URL,
            queue_name=INVENTORY_COMMANDS_QUEUE,
            exchange_name=COMMANDS_EXCHANGE,
            routing_keys=INVENTORY_COMMANDS_ROUTING_KEYS,
            dlq_name=INVENTORY_COMMANDS_DLQ,
            consumer_name=INVENTORY_COMMANDS_CONSUMER,
            sessions=sessions,
            inbox_model=InventoryInboxMessage,
            handler=handle_inventory_command,
            service_name="inventory",
        )
        tasks.append(asyncio.create_task(proj_consumer.run_forever(stop)))
        tasks.append(asyncio.create_task(cmd_consumer.run_forever(stop)))

    try:
        emit("inventory.worker.started", service="inventory", rabbitmq=bool(s.RABBITMQ_URL))
        await stop.wait()
    finally:
        alive.set(0)
        stop.set()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if rmq_publisher is not None:
            await rmq_publisher.close()
        await engine.dispose()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(run_worker())
