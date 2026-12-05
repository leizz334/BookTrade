"""Lightweight single-process asyncio worker for Trade Service (144 MiB / <=3 PG conns).

Coalesces four jobs into one asyncio event loop:
1. RabbitMQ TransactionalInboxConsumer on bt3.trade.projections (book/user read projections).
2. Local Outbox processor for flash.stock.return Redis compensation.
3. Periodic expired PENDING_PAYMENT order cancellation loop (replaces Beat for Trade).
4. Optional Flash Stream consumer loop (active ONLY when isolated_mode() is enabled).
"""

from __future__ import annotations

import asyncio
import logging
import signal
import time
from uuid import uuid4

from prometheus_client import CollectorRegistry, Gauge, start_http_server
from redis.exceptions import RedisError
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from bt_common.messaging import (
    EVENTS_EXCHANGE,
    TRADE_PROJECTIONS_DLQ,
    TRADE_PROJECTIONS_QUEUE,
    TRADE_PROJECTIONS_ROUTING_KEYS,
    TransactionalInboxConsumer,
)
from bt_common.telemetry import emit

from .config import get_settings
from .flash.consumer import StreamConsumer
from .flash.notifications import return_cancelled_stock
from .flash.runtime import FlashUnavailable, SaleKeys, isolated_mode, redis_client
from .flash.service import ActivityPaused
from .models import TradeFlashActivity, TradeInboxMessage
from .orders_service import OrderService
from .outbox import RETURN_FLASH_STOCK, process_one_local
from .projections import handle_projection_envelope

logger = logging.getLogger("booktrade.trade.worker")
TRADE_PROJECTION_CONSUMER_NAME = "trade.projections"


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


async def _maintenance_loop(
    sessions: async_sessionmaker[AsyncSession],
    stop: asyncio.Event,
) -> None:
    s = get_settings()
    order_service = OrderService()
    local_handlers = {RETURN_FLASH_STOCK: return_cancelled_stock}
    last_expiry_scan = 0.0

    while not stop.is_set():
        did_work = False
        try:
            if await process_one_local(sessions, local_handlers):
                did_work = True
            now = time.monotonic()
            if now - last_expiry_scan >= s.ORDER_EXPIRY_INTERVAL_SECONDS:
                last_expiry_scan = now
                expired = 0
                while expired < 50 and not stop.is_set():
                    async with sessions() as session:
                        delay = await order_service.cancel_next_expired(session)
                    if delay is None:
                        break
                    expired += 1
                    did_work = True
                if expired:
                    emit("trade.worker.orders_expired", service="trade", count=expired)
        except (SQLAlchemyError, OSError) as err:
            logger.warning("Trade maintenance pass failed: %s", type(err).__name__)
        if not did_work:
            await _wait_or_stop(stop, s.WORKER_POLL_INTERVAL_SECONDS)


async def _flash_stream_loop(
    sessions: async_sessionmaker[AsyncSession],
    stop: asyncio.Event,
) -> None:
    if not isolated_mode():
        return
    emit("trade.worker.flash_stream_enabled", service="trade")
    async with redis_client() as redis:
        consumers: dict[SaleKeys, StreamConsumer] = {}
        delay = 0.25
        while not stop.is_set():
            try:
                async with sessions() as session:
                    active = (
                        await session.execute(
                            select(TradeFlashActivity.uid, TradeFlashActivity.generation).where(
                                TradeFlashActivity.status == "ACTIVE",
                                TradeFlashActivity.admission_mode == "REDIS",
                            )
                        )
                    ).all()
                wanted = [SaleKeys(uid, gen) for uid, gen in active]
                consumers = {
                    key: consumers.get(key) or StreamConsumer(redis, sessions, key, uuid4().hex)
                    for key in wanted
                }
                count = 0
                failed = False
                for consumer in consumers.values():
                    if stop.is_set():
                        break
                    try:
                        count += await consumer.poll()
                    except (RedisError, SQLAlchemyError, FlashUnavailable, ActivityPaused) as err:
                        failed = True
                        logger.warning("Trade flash consumer pass failed: %s", type(err).__name__)
                if count and not failed:
                    continue
                delay = min(10.0, delay * 2) if failed else 0.25
            except SQLAlchemyError as err:
                logger.warning("Trade flash discovery failed: %s", type(err).__name__)
                delay = min(10.0, delay * 2)
            await _wait_or_stop(stop, delay)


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
    alive = Gauge("bt3_trade_worker_alive", "1 when Trade asyncio worker loop is running", registry=registry)
    alive.set(1)
    if s.METRICS_PORT:
        start_http_server(s.METRICS_PORT, registry=registry)

    tasks: list[asyncio.Task] = [asyncio.create_task(_maintenance_loop(sessions, stop))]
    if s.RABBITMQ_URL:
        inbox_consumer = TransactionalInboxConsumer(
            amqp_url=s.RABBITMQ_URL,
            queue_name=TRADE_PROJECTIONS_QUEUE,
            exchange_name=EVENTS_EXCHANGE,
            routing_keys=TRADE_PROJECTIONS_ROUTING_KEYS,
            dlq_name=TRADE_PROJECTIONS_DLQ,
            consumer_name=TRADE_PROJECTION_CONSUMER_NAME,
            sessions=sessions,
            inbox_model=TradeInboxMessage,
            handler=handle_projection_envelope,
            service_name="trade",
        )
        tasks.append(asyncio.create_task(inbox_consumer.run_forever(stop)))
    if isolated_mode():
        tasks.append(asyncio.create_task(_flash_stream_loop(sessions, stop)))

    try:
        emit("trade.worker.started", service="trade", rabbitmq=bool(s.RABBITMQ_URL), flash=isolated_mode())
        await stop.wait()
    finally:
        alive.set(0)
        stop.set()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await engine.dispose()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(run_worker())
