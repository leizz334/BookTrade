"""Lightweight single-process asyncio worker for Order Service (144 MiB / <=3 PG conns).

Coalesces:
1. RabbitMQOutboxRelay publishing order_db commands/replies (commit/release/flash_order_*).
2. RabbitMQ TransactionalInboxConsumer on bt3.order.replies and bt3.order.flash_orders.
3. Periodic Saga recovery loop probing Inventory for due IN_FLIGHT sagas + BLOCKED alert gauge.
4. Periodic expired order scanner and stuck settlement redrive.
5. Periodic low-cardinality Saga & Outbox backlog Prometheus gauges.
"""

from __future__ import annotations

import asyncio
import logging
import signal
import time

from prometheus_client import Gauge, start_http_server
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from bt_common.http_client import RECOVERY_RPC_TIMEOUT, InternalHTTPClient
from bt_common.messaging import (
    EVENTS_EXCHANGE,
    ORDER_FLASH_ORDERS_DLQ,
    ORDER_FLASH_ORDERS_QUEUE,
    ORDER_FLASH_ORDERS_ROUTING_KEYS,
    ORDER_REPLIES_DLQ,
    ORDER_REPLIES_QUEUE,
    ORDER_REPLIES_ROUTING_KEYS,
    RabbitMQOutboxRelay,
    RabbitMQPublisher,
    TransactionalInboxConsumer,
    scan_outbox_backlog,
)
from bt_common.resilience import BulkheadConfig, CircuitBreakerConfig
from bt_common.telemetry import emit
from bt_common.tracing import init_tracing, shutdown_tracing

from .config import get_settings
from .models import OrderInboxMessage, OrderOutboxEvent, SagaOperation, SagaStatus, SettlementState
from .reconciliation import redrive_stuck_settlements
from .service import OrderService, handle_flash_stock_reserved, handle_order_reply, recover_next_inflight_saga

logger = logging.getLogger("booktrade.order.worker")
ORDER_REPLIES_CONSUMER = "order.replies"
ORDER_FLASH_CONSUMER = "order.flash_orders"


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
    inventory_client: InternalHTTPClient,
    rmq_relay: RabbitMQOutboxRelay | None,
    inflight_gauge: Gauge,
    blocked_gauge: Gauge,
    pending_settlements_gauge: Gauge,
    stop: asyncio.Event,
) -> None:
    s = get_settings()
    order_service = OrderService()
    last_expiry_scan = 0.0
    last_settlement_scan = 0.0
    last_metrics_scan = 0.0
    while not stop.is_set():
        did_work = False
        try:
            if rmq_relay is not None and await rmq_relay.drain(max_batch=100) > 0:
                did_work = True

            recovered = 0
            while recovered < 20 and not stop.is_set():
                if not await recover_next_inflight_saga(sessions, inventory_client):
                    break
                recovered += 1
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
                    emit("order.worker.orders_expired", service="order", count=expired)

            if now - last_settlement_scan >= 30.0:
                last_settlement_scan = now
                redrive = await redrive_stuck_settlements(sessions, inventory_client, min_age_seconds=30)
                if redrive["healed"] or redrive["redriven"] or redrive["blocked"]:
                    emit("order.worker.settlement_redrive", service="order", **redrive)
                    did_work = True

            if now - last_metrics_scan >= 10.0:
                last_metrics_scan = now
                await scan_outbox_backlog(sessions, OrderOutboxEvent, service_name="order", channels=("RABBITMQ",))
                async with sessions() as session:
                    rows = (
                        await session.execute(
                            select(SagaOperation.status, func.count())
                            .where(SagaOperation.status.in_([SagaStatus.IN_FLIGHT, SagaStatus.BLOCKED]))
                            .group_by(SagaOperation.status)
                        )
                    ).all()
                    pending_set = (
                        await session.execute(
                            select(func.count()).where(
                                SagaOperation.settlement_state.in_(
                                    [SettlementState.PENDING_COMMIT, SettlementState.PENDING_RELEASE]
                                )
                            )
                        )
                    ).scalar_one()
                counts = {str(st): int(cnt) for st, cnt in rows}
                inflight_gauge.set(counts.get(SagaStatus.IN_FLIGHT, 0))
                blocked_gauge.set(counts.get(SagaStatus.BLOCKED, 0))
                pending_settlements_gauge.set(int(pending_set or 0))
        except asyncio.CancelledError:
            raise
        except Exception as err:
            logger.warning("Order maintenance pass failed: %s", type(err).__name__)
        if not did_work:
            await _wait_or_stop(stop, min(0.2, s.WORKER_POLL_INTERVAL_SECONDS))


async def run_worker() -> None:
    s = get_settings()
    init_tracing("order-worker")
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
    inventory_client = InternalHTTPClient(
        caller_service="order",
        target_service="inventory",
        base_url=s.INVENTORY_INTERNAL_BASE_URL,
        internal_secret=lambda: s.INTERNAL_SERVICE_SECRET,
        timeout=RECOVERY_RPC_TIMEOUT,
        max_connections=8,
        max_keepalive_connections=4,
        circuit_breaker=CircuitBreakerConfig(
            failure_threshold=5, recovery_timeout=10.0, half_open_max_calls=2, success_threshold=2
        ),
        bulkhead=BulkheadConfig(max_concurrent=6, acquire_timeout=0.05),
    )

    alive = Gauge("bt3_order_worker_alive", "1 when Order asyncio worker loop is running")
    inflight_gauge = Gauge("bt3_order_inflight_sagas", "Count of IN_FLIGHT order sagas")
    blocked_gauge = Gauge("bt3_order_blocked_sagas", "Count of BLOCKED order sagas requiring operator audit")
    pending_settlements_gauge = Gauge(
        "bt3_order_pending_settlements",
        "Count of sagas awaiting async inventory commit or release settlement",
    )
    alive.set(1)
    inflight_gauge.set(0)
    blocked_gauge.set(0)
    pending_settlements_gauge.set(0)
    if s.METRICS_PORT:
        start_http_server(s.METRICS_PORT)

    rmq_publisher = RabbitMQPublisher(s.RABBITMQ_URL) if s.RABBITMQ_URL else None
    rmq_relay = (
        RabbitMQOutboxRelay(sessions, OrderOutboxEvent, rmq_publisher, service_name="order")
        if rmq_publisher is not None
        else None
    )

    tasks: list[asyncio.Task] = [
        asyncio.create_task(
            _maintenance_loop(
                sessions,
                inventory_client,
                rmq_relay,
                inflight_gauge,
                blocked_gauge,
                pending_settlements_gauge,
                stop,
            )
        )
    ]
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
        flash_consumer = TransactionalInboxConsumer(
            amqp_url=s.RABBITMQ_URL,
            queue_name=ORDER_FLASH_ORDERS_QUEUE,
            exchange_name=EVENTS_EXCHANGE,
            routing_keys=ORDER_FLASH_ORDERS_ROUTING_KEYS,
            dlq_name=ORDER_FLASH_ORDERS_DLQ,
            consumer_name=ORDER_FLASH_CONSUMER,
            sessions=sessions,
            inbox_model=OrderInboxMessage,
            handler=handle_flash_stock_reserved,
            service_name="order",
            prefetch_count=32,
        )
        tasks.append(asyncio.create_task(reply_consumer.run_forever(stop)))
        tasks.append(asyncio.create_task(flash_consumer.run_forever(stop)))

    try:
        emit("order.worker.started", service="order", rabbitmq=bool(s.RABBITMQ_URL))
        await stop.wait()
    finally:
        emit("order.worker.stopping", service="order")
        alive.set(0)
        stop.set()
        done, pending = await asyncio.wait(tasks, timeout=10.0)
        if pending:
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
        await asyncio.gather(*done, return_exceptions=True)
        await inventory_client.aclose()
        if rmq_publisher is not None:
            await rmq_publisher.close()
        await engine.dispose()
        shutdown_tracing()
        emit("order.worker.stopped", service="order", force_cancelled=len(pending))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(run_worker())
