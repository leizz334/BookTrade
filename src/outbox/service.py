"""Durable Outbox state transitions. Business callers own the enqueue transaction."""

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import timedelta
from uuid import UUID, uuid4

from sqlalchemy import func, literal_column
from sqlalchemy.ext.asyncio import async_sessionmaker
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from src.db.models import OutboxEvent
from src.observability.telemetry import trace

OPEN = ("PENDING", "DELIVERED")
# Fixed literals let generic prepared plans prove the partial-index predicate.
OPEN_SQL = tuple(literal_column(f"'{state}'") for state in OPEN)
CLAIM_LEASE = timedelta(seconds=30)
RECEIPT_DEADLINE = timedelta(seconds=120)
EXTERNAL_TIMEOUT = 30
MAX_ATTEMPTS = 8
OUTBOX_TASK = "booktrade.outbox.consume"

Sessions = async_sessionmaker[AsyncSession]
DatabaseHandler = Callable[[AsyncSession, dict], Awaitable[None]]
ExternalHandler = Callable[[Sessions, dict], Awaitable[None]]

# Register production event types alongside their real consumers; do not emit placeholder events.
DATABASE_HANDLERS: dict[str, DatabaseHandler] = {}


@dataclass(frozen=True)
class Claim:
    event_id: UUID
    token: UUID
    trace_id: UUID | None = None


def enqueue(session: AsyncSession, event_type: str, payload: dict) -> UUID:
    event = OutboxEvent(event_type=event_type, payload=payload, trace_id=trace.get())
    session.add(event)
    return event.event_id


async def claim_next(sessions: Sessions) -> Claim | None:
    async with sessions.begin() as session:
        # Statement time is stable for the index range scan. Release the row before publishing.
        due = (
            select(OutboxEvent).where(
                OutboxEvent.status.in_(OPEN_SQL), OutboxEvent.available_at <= func.statement_timestamp(),
            ).order_by(OutboxEvent.available_at, OutboxEvent.event_id).limit(1).with_for_update(skip_locked=True)
        )
        event = (await session.exec(due)).first()
        if event is None:
            return None
        if event.attempts >= MAX_ATTEMPTS:
            _fail(event, event.last_error or "attempts_exhausted")
            return None
        token = uuid4()
        event.claim_token = token
        event.attempts += 1
        event.available_at = func.clock_timestamp() + CLAIM_LEASE
        return Claim(event.event_id, token, event.trace_id)


async def _lock_claim(session: AsyncSession, claim: Claim) -> OutboxEvent | None:
    statement = select(OutboxEvent).where(
        OutboxEvent.event_id == claim.event_id, OutboxEvent.claim_token == claim.token,
        OutboxEvent.status.in_(OPEN),
    ).with_for_update()
    return (await session.exec(statement)).one_or_none()


def _fail(event: OutboxEvent, reason: str) -> None:
    event.status = "FAILED"
    event.claim_token = None
    event.last_error = reason


def _retry(event: OutboxEvent, reason: str) -> None:
    if event.attempts >= MAX_ATTEMPTS:
        _fail(event, reason)
        return
    event.claim_token = None
    event.last_error = reason
    event.available_at = func.clock_timestamp() + timedelta(seconds=min(300, 2 ** event.attempts))


async def record_publish(sessions: Sessions, claim: Claim, *, published: bool) -> None:
    async with sessions.begin() as session:
        event = await _lock_claim(session, claim)
        if event is None:
            return  # A fast worker may have completed or a new attempt may own the claim.
        if published:
            event.status = "DELIVERED"
            event.available_at = func.clock_timestamp() + RECEIPT_DEADLINE
            event.last_error = None
        else:
            _retry(event, "publish_failed")


def _complete(event: OutboxEvent) -> None:
    event.status = "COMPLETED"
    event.completed_at = func.clock_timestamp()
    event.claim_token = None
    event.last_error = None


async def consume(
    sessions: Sessions, claim: Claim, handlers: Mapping[str, DatabaseHandler] = DATABASE_HANDLERS,
    *, external_handlers: Mapping[str, ExternalHandler] | None = None,
) -> None:
    # Type is immutable. Do not hold a row lock across an external side effect.
    if external_handlers:
        async with sessions() as session:
            event_type = (await session.exec(select(OutboxEvent.event_type).where(
                OutboxEvent.event_id == claim.event_id, OutboxEvent.claim_token == claim.token,
            ))).one_or_none()
        if event_type is None:
            return
        if external := external_handlers.get(event_type):
            await consume_external(sessions, claim, external)
            return
    handler_failed = False
    try:
        async with sessions.begin() as session:
            event = await _lock_claim(session, claim)
            if event is None:
                return
            handler = handlers.get(event.event_type)
            if handler is None:
                _fail(event, "unknown_event_type")
                return
            try:
                # Only same-database writes here, never HTTP, Redis, or SMTP calls.
                await handler(session, event.payload)
            except Exception:
                handler_failed = True
                raise  # Roll back all side effects before rescheduling.
            _complete(event)
    except Exception:
        if not handler_failed:
            raise  # If commit/connection failed, let the receipt deadline recover it.
        async with sessions.begin() as session:
            if (event := await _lock_claim(session, claim)) is not None:
                _retry(event, "handler_failed")


async def replay_failed(sessions: Sessions, event_id: UUID) -> bool:
    async with sessions.begin() as session:
        event = (await session.exec(select(OutboxEvent).where(
            OutboxEvent.event_id == event_id, OutboxEvent.status == "FAILED",
        ).with_for_update())).one_or_none()
        if event is None:
            return False
        event.status = "PENDING"
        event.attempts = 0
        event.last_error = None
        event.available_at = func.clock_timestamp()
        return True


async def consume_external(sessions: Sessions, claim: Claim, handler: ExternalHandler) -> None:
    """Fence duplicate workers before I/O without holding a PG connection during I/O."""
    async with sessions.begin() as session:
        event = await _lock_claim(session, claim)
        if event is None:
            return
        payload = event.payload
        # A duplicate message or a tardy publish receipt still carries the old token.
        fence = Claim(claim.event_id, uuid4())
        event.claim_token = fence.token
        event.status = "DELIVERED"
        event.available_at = func.clock_timestamp() + RECEIPT_DEADLINE

    failed = False
    try:
        async with asyncio.timeout(EXTERNAL_TIMEOUT):
            await handler(sessions, payload)
    except Exception:
        failed = True

    # A crash after the external side effect but before this receipt can repeat SMTP.
    async with sessions.begin() as session:
        if (event := await _lock_claim(session, fence)) is not None:
            if failed:
                _retry(event, "handler_failed")
            else:
                _complete(event)
