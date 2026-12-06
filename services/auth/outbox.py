"""Transactional local Outbox for Auth Service (verification emails & Redis security sync)."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import timedelta
from uuid import UUID, uuid4

from redis.asyncio import Redis
from sqlalchemy import func, literal_column, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from bt_common.messaging import ROUTING_USER_UPSERTED, enqueue_rabbitmq_event
from bt_common.telemetry import trace_id_var

from .config import get_settings
from .models import AuthOutboxEvent, AuthUser
from .security_sync import sync_user_security_state_redis

VERIFY_EMAIL = "auth.email.verify"
SYNC_SECURITY_STATE = "auth.security_state.sync"
USER_UPSERTED = ROUTING_USER_UPSERTED
OPEN = ("PENDING", "DELIVERED")
OPEN_SQL = tuple(literal_column(f"'{state}'") for state in OPEN)
CLAIM_LEASE = timedelta(seconds=30)
RECEIPT_DEADLINE = timedelta(seconds=120)
EXTERNAL_TIMEOUT = 30
MAX_ATTEMPTS = 8

Sessions = async_sessionmaker[AsyncSession]
ExternalHandler = Callable[[Sessions, dict], Awaitable[None]]


@dataclass(frozen=True)
class Claim:
    event_id: UUID
    token: UUID
    trace_id: UUID | None = None


def enqueue_local(session: AsyncSession, event_type: str, payload: dict) -> UUID:
    event = AuthOutboxEvent(
        channel="LOCAL_CELERY",
        event_type=event_type,
        payload=payload,
        trace_id=trace_id_var.get(),
    )
    session.add(event)
    return event.event_id


def queue_verification(session: AsyncSession, user_uid: UUID) -> UUID:
    return enqueue_local(session, VERIFY_EMAIL, {"user_uid": str(user_uid)})


def queue_security_sync(session: AsyncSession, user_uid: UUID) -> UUID:
    return enqueue_local(session, SYNC_SECURITY_STATE, {"user_uid": str(user_uid)})


def queue_user_upserted(session: AsyncSession, user: AuthUser) -> UUID:
    return enqueue_rabbitmq_event(
        session,
        AuthOutboxEvent,
        routing_key=ROUTING_USER_UPSERTED,
        event_type=USER_UPSERTED,
        producer="auth",
        aggregate_id=user.uid,
        aggregate_version=int(user.profile_version),
        payload={
            "user_uid": str(user.uid),
            "username": user.username,
            "is_verified": bool(user.is_verified),
            "is_active": bool(user.is_active),
            "source_version": int(user.profile_version),
        },
    )


async def deliver_verification(sessions: Sessions, payload: dict) -> None:
    from .mail import create_message, email_link, get_mail
    from .security import create_email_token

    uid = UUID(payload["user_uid"])
    async with sessions() as session:
        query = select(AuthUser.email).where(
            AuthUser.uid == uid, AuthUser.is_verified.is_(False), AuthUser.is_active.is_(True)
        )
        email = (await session.execute(query)).scalar_one_or_none()
    if email is None:
        return
    link = email_link("verify", create_email_token(uid, "verify"))
    await get_mail().send_message(
        create_message([email.strip()], "Verify your email", f'<a href="{link}">Verify email</a>')
    )


async def deliver_security_sync(
    sessions: Sessions,
    payload: dict,
    *,
    redis_client: Redis | None = None,
) -> None:
    uid = UUID(payload["user_uid"])
    async with sessions() as session:
        row = (
            await session.execute(
                select(AuthUser.security_version, AuthUser.is_active).where(AuthUser.uid == uid)
            )
        ).one_or_none()
    if row is None:
        return
    sec_ver, is_active = row
    if redis_client is not None:
        await sync_user_security_state_redis(
            uid,
            security_version=int(sec_ver),
            is_active=bool(is_active),
            redis_client=redis_client,
            strict=True,
        )
        return
    async with Redis.from_url(get_settings().REDIS_URL, socket_connect_timeout=1.0, socket_timeout=1.0) as client:
        await sync_user_security_state_redis(
            uid,
            security_version=int(sec_ver),
            is_active=bool(is_active),
            redis_client=client,
            strict=True,
        )


EXTERNAL_HANDLERS: dict[str, ExternalHandler] = {
    VERIFY_EMAIL: deliver_verification,
    SYNC_SECURITY_STATE: deliver_security_sync,
}


async def claim_next_local(sessions: Sessions) -> Claim | None:
    async with sessions.begin() as session:
        due = (
            select(AuthOutboxEvent)
            .where(
                AuthOutboxEvent.channel == literal_column("'LOCAL_CELERY'"),
                AuthOutboxEvent.status.in_(OPEN_SQL),
                AuthOutboxEvent.available_at <= func.statement_timestamp(),
            )
            .order_by(AuthOutboxEvent.available_at, AuthOutboxEvent.event_id)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        event = (await session.execute(due)).scalar_one_or_none()
        if event is None:
            return None
        if event.attempts >= MAX_ATTEMPTS:
            event.status = "FAILED"
            event.claim_token = None
            event.last_error = event.last_error or "attempts_exhausted"
            return None
        token = uuid4()
        event.claim_token = token
        event.attempts += 1
        event.available_at = func.clock_timestamp() + CLAIM_LEASE
        return Claim(event.event_id, token, event.trace_id)


async def _lock_claim(session: AsyncSession, claim: Claim) -> AuthOutboxEvent | None:
    stmt = (
        select(AuthOutboxEvent)
        .where(
            AuthOutboxEvent.event_id == claim.event_id,
            AuthOutboxEvent.claim_token == claim.token,
            AuthOutboxEvent.status.in_(OPEN),
        )
        .with_for_update()
    )
    return (await session.execute(stmt)).scalar_one_or_none()


def _retry(event: AuthOutboxEvent, reason: str) -> None:
    if event.attempts >= MAX_ATTEMPTS:
        event.status = "FAILED"
        event.claim_token = None
        event.last_error = reason
        return
    event.claim_token = None
    event.last_error = reason
    event.available_at = func.clock_timestamp() + timedelta(seconds=min(300, 2**event.attempts))


async def record_publish(sessions: Sessions, claim: Claim, *, published: bool) -> None:
    async with sessions.begin() as session:
        event = await _lock_claim(session, claim)
        if event is None:
            return
        if published:
            event.status = "DELIVERED"
            event.available_at = func.clock_timestamp() + RECEIPT_DEADLINE
            event.last_error = None
        else:
            _retry(event, "publish_failed")


async def consume_external(
    sessions: Sessions,
    claim: Claim,
    handlers: Mapping[str, ExternalHandler] = EXTERNAL_HANDLERS,
) -> None:
    async with sessions.begin() as session:
        event = await _lock_claim(session, claim)
        if event is None:
            return
        handler = handlers.get(event.event_type)
        if handler is None:
            event.status = "FAILED"
            event.claim_token = None
            event.last_error = "unknown_event_type"
            return
        payload = event.payload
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

    async with sessions.begin() as session:
        if (event := await _lock_claim(session, fence)) is not None:
            if failed:
                _retry(event, "handler_failed")
            else:
                event.status = "COMPLETED"
                event.completed_at = func.clock_timestamp()
                event.claim_token = None
                event.last_error = None
