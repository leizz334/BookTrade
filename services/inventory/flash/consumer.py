"""Redis Stream consumer for Inventory Service flash sales.

Durably persists FlashRequest(PROCESSING) + InventoryReservation(RESERVED) + flash.stock_reserved.v1
RABBITMQ Outbox in a single inventory_db transaction, and calls XACK ONLY AFTER PG commit succeeds.
"""

from __future__ import annotations

import logging

from opentelemetry.trace import SpanKind
from redis.asyncio import Redis

from bt_common.telemetry import emit, safe_traceparent, traced, traceparent_var
from bt_common.tracing import current_traceparent, start_span

from ..models import FlashRequestStatus
from ..outbox import Sessions
from ..reservations_service import reservation_id_for_order
from .runtime import GROUP, REPAIR, FlashUnavailable, SaleKeys, decode
from .service import FlashSaleService

logger = logging.getLogger("booktrade.inventory.flash")


class StreamConsumer:
    def __init__(self, redis: Redis, sessions: Sessions, keys: SaleKeys, name: str, *, min_idle_ms: int = 10_000):
        self.redis, self.sessions, self.keys, self.name = redis, sessions, keys, name
        self.min_idle_ms = min_idle_ms
        self.cursor = "0-0"
        self.repair_cursor = 0
        self.service = FlashSaleService()

    async def process(self, message_id: str, fields: dict) -> None:
        try:
            purchase = decode(fields["purchase"])
        except (TypeError, KeyError, ValueError) as error:
            raise FlashUnavailable("Invalid flash Stream payload") from error
        if (purchase.activity_uid, purchase.generation) != (self.keys.activity, self.keys.generation):
            raise FlashUnavailable()
        upstream_tp = safe_traceparent(purchase.traceparent)
        res_id = reservation_id_for_order(purchase.uid)
        with traced(purchase.trace_id):
            with start_span(
                "flash.stream.reserve",
                service="inventory",
                kind=SpanKind.CONSUMER,
                parent_traceparent=upstream_tp,
                link_traceparent=upstream_tp,
                link_kind="redis_stream",
                attributes={
                    "bt3.service": "inventory",
                    "bt3.flash_request_id": str(purchase.uid),
                    "bt3.activity_uid": str(purchase.activity_uid),
                    "bt3.order_uid": str(purchase.uid),
                    "bt3.reservation_id": str(res_id),
                },
            ):
                active_tp = current_traceparent() or upstream_tp
                tp_token = traceparent_var.set(active_tp)
                try:
                    async with self.sessions.begin() as session:
                        result = await self.service.reserve_flash_request(session, purchase, defer_paused=True)
                        status, order_id = result.status, result.order_uid
                        reserved = session.info.get("flash_stock_reserved")
                finally:
                    traceparent_var.reset(tp_token)
                if reserved:
                    emit(
                        "flash.stock_reserved",
                        service="inventory",
                        flash_request_id=purchase.uid,
                        order_id=purchase.uid,
                        reservation_id=res_id,
                        lane="flash_stream",
                    )
                if status == FlashRequestStatus.PROCESSING:
                    await self.keys.mark_processing(self.redis, purchase, message_id)
                else:
                    await self.keys.finish(self.redis, purchase, message_id, status)
                emit("flash.ack", service="inventory", flash_request_id=purchase.uid, order_id=order_id, outcome=status)

    async def repair_prepared(self) -> int:
        """Re-enqueue any PREPARING ledger records whose initial XADD failed or lost its reply."""
        self.repair_cursor, records = await self.redis.hscan(
            self.keys.ledger, self.repair_cursor, match="r:*", count=100
        )
        repaired = 0
        for key, raw in records.items():
            if '"status":"PREPARING"' in raw:
                repaired += int(
                    await self.redis.eval(REPAIR, 2, self.keys.ledger, self.keys.stream, self.keys.generation, key)
                )
        return repaired

    async def poll(self, *, count: int = 32, stop=None) -> int:
        if stop is not None and stop.is_set():
            return 0
        await self.repair_prepared()
        if stop is not None and stop.is_set():
            return 0
        stream = self.keys.stream
        pending = await self.redis.xpending(stream, GROUP)
        claimed = []
        if pending["pending"]:
            self.cursor, claimed, removed = await self.redis.xautoclaim(
                stream, GROUP, self.name, self.min_idle_ms, self.cursor, count=count
            )
            if removed:
                raise FlashUnavailable("An unacknowledged Stream entry was removed")
        new = (
            await self.redis.xreadgroup(GROUP, self.name, {stream: ">"}, count=count - len(claimed))
            if len(claimed) < count
            else []
        )
        messages = claimed + [message for _, items in new for message in items]
        processed = 0
        for message in messages:
            if stop is not None and stop.is_set():
                break
            await self.process(*message)
            processed += 1
        return processed
