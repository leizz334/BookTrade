"""Transactional local Outbox for Inventory Service (LOCAL_CELERY channel, e.g. flash.stock.return)."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from datetime import timedelta
from uuid import UUID, uuid4

from sqlalchemy import func, literal_column, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from bt_common.telemetry import trace_id_var

from .models import InventoryOutboxEvent

RETURN_FLASH_STOCK = "flash.stock.return"
OPEN = ("PENDING", "DELIVERED")
OPEN_SQL = tuple(literal_column(f"'{state}'") for state in OPEN)
CLAIM_LEASE = timedelta(seconds=30)
MAX_ATTEMPTS = 8

Sessions = async_sessionmaker[AsyncSession]
LocalHandler = Callable[[Sessions, dict], Awaitable[None]]


def enqueue_local(session: AsyncSession, event_type: str, payload: dict) -> UUID:
    event = InventoryOutboxEvent(
        channel="LOCAL_CELERY",
        event_type=event_type,
        payload=payload,
        trace_id=trace_id_var.get(),
    )
    session.add(event)
    return event.event_id


async def process_one_local(
    sessions: Sessions,
    handlers: Mapping[str, LocalHandler],
) -> bool:
    """Claim one due LOCAL_CELERY event with SKIP LOCKED, execute handler, and record receipt."""
    async with sessions.begin() as session:
        due = (
            select(InventoryOutboxEvent)
            .where(
                InventoryOutboxEvent.channel == literal_column("'LOCAL_CELERY'"),
                InventoryOutboxEvent.status.in_(OPEN_SQL),
                InventoryOutboxEvent.available_at <= func.statement_timestamp(),
            )
            .order_by(InventoryOutboxEvent.available_at, InventoryOutboxEvent.event_id)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        event = (await session.execute(due)).scalar_one_or_none()
        if event is None:
            return False
        if event.attempts >= MAX_ATTEMPTS:
            event.status = "FAILED"
            event.claim_token = None
            event.last_error = event.last_error or "attempts_exhausted"
            return True
        handler = handlers.get(event.event_type)
        if handler is None:
            event.status = "FAILED"
            event.claim_token = None
            event.last_error = "unknown_event_type"
            return True
        fence = uuid4()
        event_id = event.event_id
        payload = dict(event.payload)
        event.claim_token = fence
        event.attempts += 1
        event.status = "DELIVERED"
        event.available_at = func.clock_timestamp() + CLAIM_LEASE

    failed = False
    try:
        async with asyncio.timeout(10.0):
            await handler(sessions, payload)
    except Exception:
        failed = True

    async with sessions.begin() as session:
        locked = (
            await session.execute(
                select(InventoryOutboxEvent)
                .where(
                    InventoryOutboxEvent.event_id == event_id,
                    InventoryOutboxEvent.claim_token == fence,
                    InventoryOutboxEvent.status.in_(OPEN),
                )
                .with_for_update()
            )
        ).scalar_one_or_none()
        if locked is not None:
            if failed:
                if locked.attempts >= MAX_ATTEMPTS:
                    locked.status = "FAILED"
                    locked.claim_token = None
                    locked.last_error = "handler_failed"
                else:
                    locked.claim_token = None
                    locked.last_error = "handler_failed"
                    locked.available_at = func.clock_timestamp() + timedelta(seconds=min(300, 2**locked.attempts))
            else:
                locked.status = "COMPLETED"
                locked.completed_at = func.clock_timestamp()
                locked.claim_token = None
                locked.last_error = None
    return True
