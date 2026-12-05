"""Lightweight single-process asyncio worker for Order Service (144 MiB / <=3 PG conns).

Coalesces:
1. RabbitMQOutboxRelay publishing order_db commands (commit_reservation / release_reservation).
2. RabbitMQ TransactionalInboxConsumer on bt3.order.replies (reservation_committed / released).
3. Periodic Saga recovery & expired order scanner (wired in BT3-M3-T2 / T3).
"""

from __future__ import annotations

import asyncio
import logging
import signal

from prometheus_client import CollectorRegistry, Gauge, start_http_server
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from bt_common.messaging import (
    EVENTS_EXCHANGE,
    ORDER_REPLIES_DLQ,
    ORDER_REPLIES_QUEUE,
    ORDER_REPLIES_ROUTING_KEYS,
    RabbitMQOutboxRelay,
    RabbitMQPublisher,
    TransactionalInboxConsumer,
)
from bt_common.telemetry import emit

from .config import get_settings
from .models import OrderInboxMessage, OrderOutboxEvent
from .service import handle_order_reply

logger = logging.getLogger("booktrade.order.worker")
ORDER_REPLIES_CONSUMER = "order.replies"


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


async def _relay_loop(
    rmq_relay: RabbitMQOutboxRelay | None,
    stop: asyncio.Event,
) -> None:
    s = get_settings()
    while not stop.is_set():
        did_work = False
        try:
            if rmq_relay is not None and await rmq_relay.drain(max_batch=50) > 0:
                did_work = True
        except (SQLAlchemyError, OSError) as err:
            logger.warning("Order relay pass failed: %s", type(err).__name__)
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
    alive = Gauge("bt3_order_worker_alive", "1 when Order asyncio worker loop is running", registry=registry)
    alive.set(1)
    if s.METRICS_PORT:
        start_http_server(s.METRICS_PORT, registry=registry)

    rmq_publisher = RabbitMQPublisher(s.RABBITMQ_URL) if s.RABBITMQ_URL else None
    rmq_relay = (
        RabbitMQOutboxRelay(sessions, OrderOutboxEvent, rmq_publisher, service_name="order")
        if rmq_publisher is not None
        else None
    )

    tasks: list[asyncio.Task] = [asyncio.create_task(_relay_loop(rmq_relay, stop))]
    if s.RABBITMQ_URL:
        reply_consumer = TransactionalInboxConsumer(
            amqp_url=s.RABBITMQ_URL,
            queue_name=ORDER_REPLIES_QUEUE,
            exchange_name=EVENTS_EXCHANGE,
            routing_keys=ORDER_REPLIES_ROUTING_KEYS,
            dlq_name=ORDER_REPLIES_DLQ,
            consumer_name=ORDER_REPLIES_CONSUMER,
            sessions=sessions,
            inbox_model=OrderInboxMessage,
            handler=handle_order_reply,
            service_name="order",
        )
        tasks.append(asyncio.create_task(reply_consumer.run_forever(stop)))

    try:
        emit("order.worker.started", service="order", rabbitmq=bool(s.RABBITMQ_URL))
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
