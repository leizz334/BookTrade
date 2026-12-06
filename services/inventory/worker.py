"""Lightweight single-process asyncio worker for Inventory Service (144 MiB / <=3 PG conns).

Coalesces jobs into one asyncio event loop:
1. RabbitMQ TransactionalInboxConsumer on bt3.inventory.projections (book/user read projections).
2. RabbitMQ TransactionalInboxConsumer on bt3.inventory.commands (commit & release reservation).
3. RabbitMQ TransactionalInboxConsumer on bt3.inventory.flash_replies (order_created / order_rejected).
4. RabbitMQOutboxRelay publishing inventory_db RABBITMQ events/replies.
5. Flash StreamConsumer (draining ACTIVE Redis Streams into PG reservations + Outbox) &
   LOCAL_CELERY Outbox loop (flash.stock.return Redis compensation).
6. Periodic stale RESERVED reservation, local stock conservation, Outbox backlog, and RabbitMQ
   queue/DLQ depth Prometheus gauges (alerting only; NEVER auto-releases!).
"""

from __future__ import annotations

import asyncio
import logging
import os
import signal
import time
from uuid import UUID

from prometheus_client import Gauge, start_http_server
from redis.exceptions import RedisError
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from bt_common.messaging import (
    COMMANDS_EXCHANGE,
    EVENTS_EXCHANGE,
    INVENTORY_COMMANDS_DLQ,
    INVENTORY_COMMANDS_QUEUE,
    INVENTORY_COMMANDS_ROUTING_KEYS,
    INVENTORY_FLASH_REPLIES_DLQ,
    INVENTORY_FLASH_REPLIES_QUEUE,
    INVENTORY_FLASH_REPLIES_ROUTING_KEYS,
    INVENTORY_PROJECTIONS_DLQ,
    INVENTORY_PROJECTIONS_QUEUE,
    INVENTORY_PROJECTIONS_ROUTING_KEYS,
    RabbitMQOutboxRelay,
    RabbitMQPublisher,
    TransactionalInboxConsumer,
    export_rabbitmq_queue_metrics,
    scan_outbox_backlog,
)
from bt_common.telemetry import emit
from bt_common.tracing import init_tracing, shutdown_tracing

from .config import get_settings
from .flash.consumer import StreamConsumer
from .flash.notifications import return_cancelled_stock
from .flash.replies import handle_flash_order_reply, make_redis_ledger_sync_hook
from .flash.runtime import FlashUnavailable, SaleKeys, redis_client
from .flash.service import ActivityPaused
from .models import (
    FlashActivityStatus,
    FlashRequestStatus,
    InventoryFlashActivity,
    InventoryFlashRequest,
    InventoryInboxMessage,
    InventoryOutboxEvent,
)
from .outbox import RETURN_FLASH_STOCK, process_one_local
from .projections import handle_projection_envelope
from .reservations_service import handle_inventory_command, list_stale_reservations, reconcile_inventory

logger = logging.getLogger("booktrade.inventory.worker")
INVENTORY_PROJECTION_CONSUMER = "inventory.projections"
INVENTORY_COMMANDS_CONSUMER = "inventory.commands"
INVENTORY_FLASH_REPLIES_CONSUMER = "inventory.flash_replies"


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
    processing_flash_gauge: Gauge,
    conservation_gauge: Gauge,
    stop: asyncio.Event,
) -> None:
    s = get_settings()
    last_fast_scan = 0.0
    last_stale_scan = 0.0
    while not stop.is_set():
        did_work = False
        try:
            if rmq_relay is not None and await rmq_relay.drain(max_batch=100) > 0:
                did_work = True
            now = time.monotonic()
            if now - last_fast_scan >= 10.0:
                last_fast_scan = now
                await scan_outbox_backlog(sessions, InventoryOutboxEvent, service_name="inventory")
                async with sessions() as session:
                    proc_cnt = (
                        await session.execute(
                            select(func.count()).where(
                                InventoryFlashRequest.status == FlashRequestStatus.PROCESSING
                            )
                        )
                    ).scalar_one()
                processing_flash_gauge.set(int(proc_cnt or 0))
                if s.RABBITMQ_URL:
                    try:
                        await export_rabbitmq_queue_metrics(s.RABBITMQ_URL)
                    except asyncio.CancelledError:
                        raise
                    except Exception as mq_err:
                        logger.warning("RabbitMQ queue metrics scan deferred: %s", type(mq_err).__name__)
            if now - last_stale_scan >= 30.0:
                last_stale_scan = now
                async with sessions() as session:
                    stale = await list_stale_reservations(
                        session,
                        older_than_seconds=s.STALE_RESERVATION_THRESHOLD_SECONDS,
                        limit=200,
                    )
                    audit = await reconcile_inventory(session)
                stale_gauge.set(len(stale))
                diffs = (
                    int(audit.get("flash_balance_violations", 0))
                    + int(audit.get("listing_flash_stock_diffs", 0))
                    + int(audit.get("listing_reserved_stock_diffs", 0))
                    + int(audit.get("flash_reserved_diffs", 0))
                    + int(audit.get("negative_stock_rows", 0))
                )
                conservation_gauge.set(diffs)
                if stale:
                    emit("inventory.reservations.stale_alert", service="inventory", count=len(stale))
                if diffs > 0:
                    emit("inventory.conservation.mismatch_alert", service="inventory", discrepancies=diffs)
        except asyncio.CancelledError:
            raise
        except Exception as err:
            logger.warning("Inventory relay/audit pass failed: %s", type(err).__name__)
        if not did_work:
            await _wait_or_stop(stop, min(0.2, s.WORKER_POLL_INTERVAL_SECONDS))


async def _flash_stream_and_local_outbox_loop(
    sessions: async_sessionmaker[AsyncSession],
    stop: asyncio.Event,
) -> None:
    """Drain LOCAL_CELERY flash.stock.return Outbox & ACTIVE Redis flash Streams inside inventory-worker."""
    s = get_settings()
    consumer_name = f"inv-worker-{os.getpid()}"
    local_handlers = {RETURN_FLASH_STOCK: return_cancelled_stock}
    consumers: dict[tuple[UUID, int], StreamConsumer] = {}
    r_cli = redis_client(max_connections=16)
    try:
        while not stop.is_set():
            did_work = False
            try:
                for _ in range(30):
                    if stop.is_set() or not await process_one_local(sessions, local_handlers):
                        break
                    did_work = True

                async with sessions() as session:
                    active_rows = (
                        await session.execute(
                            select(InventoryFlashActivity.uid, InventoryFlashActivity.generation).where(
                                InventoryFlashActivity.admission_mode == "REDIS",
                                InventoryFlashActivity.status == FlashActivityStatus.ACTIVE,
                            )
                        )
                    ).all()
                active_keys = {(uid, int(gen)) for uid, gen in active_rows}
                for stale_key in list(consumers):
                    if stale_key not in active_keys:
                        consumers.pop(stale_key, None)

                for act_uid, gen in active_rows:
                    if stop.is_set():
                        break
                    key = (act_uid, int(gen))
                    consumer = consumers.get(key)
                    if consumer is None:
                        consumer = StreamConsumer(
                            r_cli,
                            sessions,
                            SaleKeys(act_uid, int(gen)),
                            consumer_name,
                            min_idle_ms=s.FLASH_STREAM_MIN_IDLE_MS,
                        )
                        consumers[key] = consumer
                    try:
                        processed = await consumer.poll(count=32, stop=stop)
                        if processed > 0:
                            did_work = True
                    except (ActivityPaused, FlashUnavailable, RedisError) as err:
                        logger.warning(
                            "Flash stream poll deferred for %s gen=%s: %s",
                            act_uid,
                            gen,
                            type(err).__name__,
                        )
            except asyncio.CancelledError:
                raise
            except Exception as err:
                logger.warning("Inventory flash loop pass failed: %s", type(err).__name__)
            if not did_work:
                await _wait_or_stop(stop, min(0.25, s.WORKER_POLL_INTERVAL_SECONDS))
    finally:
        await r_cli.aclose()


async def run_worker() -> None:
    s = get_settings()
    init_tracing("inventory-worker")
    stop = _shutdown_event()
    engine = create_async_engine(
        s.DATABASE_URL,
        hide_parameters=True,
        pool_pre_ping=True,
        pool_size=s.DB_POOL_SIZE,
        max_overflow=s.DB_MAX_OVERFLOW,
        pool_timeout=s.DB_POOL_TIMEOUT_SECONDS,
    )
    sessions = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    alive = Gauge("bt3_inventory_worker_alive", "1 when Inventory asyncio worker loop is running")
    stale_gauge = Gauge(
        "bt3_inventory_stale_reservations",
        "Count of RESERVED inventory reservations older than alert threshold",
    )
    processing_flash_gauge = Gauge(
        "bt3_inventory_processing_flash_requests",
        "Count of in-flight PROCESSING flash requests awaiting Order reply",
    )
    conservation_gauge = Gauge(
        "bt3_inventory_conservation_discrepancies",
        "Sum of local stock conservation discrepancies detected by periodic inventory audit",
    )
    alive.set(1)
    stale_gauge.set(0)
    processing_flash_gauge.set(0)
    conservation_gauge.set(0)
    if s.METRICS_PORT:
        start_http_server(s.METRICS_PORT)

    rmq_publisher = RabbitMQPublisher(s.RABBITMQ_URL) if s.RABBITMQ_URL else None
    rmq_relay = (
        RabbitMQOutboxRelay(sessions, InventoryOutboxEvent, rmq_publisher, service_name="inventory")
        if rmq_publisher is not None
        else None
    )

    flash_sync_redis = redis_client(max_connections=8)
    tasks: list[asyncio.Task] = [
        asyncio.create_task(
            _relay_and_audit_loop(
                sessions,
                rmq_relay,
                stale_gauge,
                processing_flash_gauge,
                conservation_gauge,
                stop,
            )
        ),
        asyncio.create_task(_flash_stream_and_local_outbox_loop(sessions, stop)),
    ]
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
        flash_reply_consumer = TransactionalInboxConsumer(
            amqp_url=s.RABBITMQ_URL,
            queue_name=INVENTORY_FLASH_REPLIES_QUEUE,
            exchange_name=EVENTS_EXCHANGE,
            routing_keys=INVENTORY_FLASH_REPLIES_ROUTING_KEYS,
            dlq_name=INVENTORY_FLASH_REPLIES_DLQ,
            consumer_name=INVENTORY_FLASH_REPLIES_CONSUMER,
            sessions=sessions,
            inbox_model=InventoryInboxMessage,
            handler=handle_flash_order_reply,
            service_name="inventory",
            prefetch_count=32,
            on_after_commit_before_ack=make_redis_ledger_sync_hook(flash_sync_redis),
        )
        tasks.append(asyncio.create_task(proj_consumer.run_forever(stop)))
        tasks.append(asyncio.create_task(cmd_consumer.run_forever(stop)))
        tasks.append(asyncio.create_task(flash_reply_consumer.run_forever(stop)))

    try:
        emit("inventory.worker.started", service="inventory", rabbitmq=bool(s.RABBITMQ_URL))
        await stop.wait()
    finally:
        emit("inventory.worker.stopping", service="inventory")
        alive.set(0)
        stop.set()
        done, pending = await asyncio.wait(tasks, timeout=10.0)
        if pending:
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
        await asyncio.gather(*done, return_exceptions=True)
        await flash_sync_redis.aclose()
        if rmq_publisher is not None:
            await rmq_publisher.close()
        await engine.dispose()
        shutdown_tracing()
        emit("inventory.worker.stopped", service="inventory", force_cancelled=len(pending))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(run_worker())
