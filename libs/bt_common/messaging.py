"""Shared RabbitMQ messaging primitives: standard V2 envelope, dual-channel Outbox relay,
transactional Inbox consumer, retries, durable DLQ, and authorized replay.

Strictly contains zero business ORM models or cross-service domain logic.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
import hashlib
import json
import logging
from typing import Any, Literal
from uuid import UUID, uuid4

import aio_pika
from aio_pika import DeliveryMode, ExchangeType, Message
from aio_pika.abc import AbstractChannel, AbstractConnection, AbstractExchange, AbstractIncomingMessage
from aio_pika.exceptions import AMQPError, DeliveryError
from aiormq.exceptions import PublishError
from opentelemetry.trace import SpanKind
from pamqp import commands as pamqp_commands
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from sqlalchemy import func, literal_column, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .telemetry import (
    BT3_INBOX_CONSUMED,
    BT3_OUTBOX_OLDEST_AGE,
    BT3_OUTBOX_PENDING,
    BT3_OUTBOX_PUBLISHED,
    BT3_RABBITMQ_DLQ_MESSAGES,
    BT3_RABBITMQ_QUEUE_MESSAGES,
    emit,
    safe_traceparent,
    trace_id_var,
    traceparent_var,
)
from .tracing import current_traceparent, start_span

logger = logging.getLogger("booktrade.bt3.messaging")

EVENTS_EXCHANGE = "bt3.events"
COMMANDS_EXCHANGE = "bt3.commands"
DLX_EXCHANGE = "bt3.dlx"

ROUTING_USER_UPSERTED = "user.upserted.v1"
ROUTING_BOOK_UPSERTED = "book.upserted.v1"
ROUTING_BOOK_DELETED = "book.deleted.v1"
ROUTING_COMMIT_RESERVATION = "inventory.commit_reservation.v1"
ROUTING_RELEASE_RESERVATION = "inventory.release_reservation.v1"
ROUTING_RESERVATION_COMMITTED = "inventory.reservation_committed.v1"
ROUTING_RESERVATION_RELEASED = "inventory.reservation_released.v1"
ROUTING_FLASH_STOCK_RESERVED = "flash.stock_reserved.v1"
ROUTING_FLASH_ORDER_CREATED = "flash.order_created.v1"
ROUTING_FLASH_ORDER_REJECTED = "flash.order_rejected.v1"

TRADE_PROJECTIONS_QUEUE = "bt3.trade.projections"
TRADE_PROJECTIONS_DLQ = "bt3.trade.projections.dlq"
TRADE_PROJECTIONS_ROUTING_KEYS = (
    ROUTING_BOOK_UPSERTED,
    ROUTING_BOOK_DELETED,
    ROUTING_USER_UPSERTED,
)

INVENTORY_PROJECTIONS_QUEUE = "bt3.inventory.projections"
INVENTORY_PROJECTIONS_DLQ = "bt3.inventory.projections.dlq"
INVENTORY_PROJECTIONS_ROUTING_KEYS = (
    ROUTING_BOOK_UPSERTED,
    ROUTING_BOOK_DELETED,
    ROUTING_USER_UPSERTED,
)

INVENTORY_COMMANDS_QUEUE = "bt3.inventory.commands"
INVENTORY_COMMANDS_DLQ = "bt3.inventory.commands.dlq"
INVENTORY_COMMANDS_ROUTING_KEYS = (
    ROUTING_COMMIT_RESERVATION,
    ROUTING_RELEASE_RESERVATION,
)

ORDER_REPLIES_QUEUE = "bt3.order.replies"
ORDER_REPLIES_DLQ = "bt3.order.replies.dlq"
ORDER_REPLIES_ROUTING_KEYS = (
    ROUTING_RESERVATION_COMMITTED,
    ROUTING_RESERVATION_RELEASED,
)

ORDER_FLASH_ORDERS_QUEUE = "bt3.order.flash_orders"
ORDER_FLASH_ORDERS_DLQ = "bt3.order.flash_orders.dlq"
ORDER_FLASH_ORDERS_ROUTING_KEYS = (ROUTING_FLASH_STOCK_RESERVED,)

INVENTORY_FLASH_REPLIES_QUEUE = "bt3.inventory.flash_replies"
INVENTORY_FLASH_REPLIES_DLQ = "bt3.inventory.flash_replies.dlq"
INVENTORY_FLASH_REPLIES_ROUTING_KEYS = (
    ROUTING_FLASH_ORDER_CREATED,
    ROUTING_FLASH_ORDER_REJECTED,
)

DEFAULT_CLAIM_LEASE = timedelta(seconds=30)
DEFAULT_MAX_OUTBOX_ATTEMPTS = 8
DEFAULT_PUBLISH_TIMEOUT = 5.0


class MessagingError(Exception):
    """Base error for RabbitMQ publishing / consumption failures."""


class UnroutableMessageError(MessagingError):
    """Raised when mandatory=True publish is returned by broker with no bound queue."""


class PublishConfirmError(MessagingError):
    """Raised when RabbitMQ Publisher Confirm fails, NACKs, times out, or disconnects."""


class PermanentMessageError(MessagingError):
    """Raised by consumer handlers for non-retryable poison payloads -> immediate DLQ."""


class MessageEnvelope(BaseModel):
    """Frozen BT3 V2 message envelope (Contract Section 3.1)."""

    model_config = ConfigDict(extra="forbid")

    message_id: UUID
    kind: Literal["EVENT", "COMMAND", "REPLY"]
    type: str = Field(min_length=1, max_length=100)
    schema_version: int = Field(default=1, ge=1)
    producer: str = Field(min_length=1, max_length=64)
    aggregate_id: UUID
    aggregate_version: int | None = Field(default=None, ge=0)
    correlation_id: UUID
    causation_id: UUID | None = None
    traceparent: str | None = Field(default=None, max_length=128)
    occurred_at: datetime
    payload: dict[str, Any]


def canonical_payload_hash(payload: Mapping[str, Any]) -> str:
    """Deterministic SHA-256 hex digest of a JSON-serializable payload mapping."""
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def build_envelope(
    *,
    event_type: str,
    producer: str,
    aggregate_id: UUID,
    payload: dict[str, Any],
    kind: Literal["EVENT", "COMMAND", "REPLY"] = "EVENT",
    schema_version: int = 1,
    aggregate_version: int | None = None,
    correlation_id: UUID | None = None,
    causation_id: UUID | None = None,
    traceparent: str | None = None,
    message_id: UUID | None = None,
    occurred_at: datetime | None = None,
) -> MessageEnvelope:
    corr = correlation_id or trace_id_var.get() or uuid4()
    eff_tp = safe_traceparent(traceparent) or current_traceparent() or traceparent_var.get()
    return MessageEnvelope(
        message_id=message_id or uuid4(),
        kind=kind,
        type=event_type,
        schema_version=schema_version,
        producer=producer,
        aggregate_id=aggregate_id,
        aggregate_version=aggregate_version,
        correlation_id=corr,
        causation_id=causation_id,
        traceparent=eff_tp,
        occurred_at=occurred_at or datetime.now(UTC),
        payload=payload,
    )


def exchange_for_kind(kind: str) -> str:
    return COMMANDS_EXCHANGE if kind == "COMMAND" else EVENTS_EXCHANGE


def enqueue_rabbitmq_event(
    session: AsyncSession,
    outbox_model: type[Any],
    *,
    routing_key: str,
    event_type: str,
    producer: str,
    aggregate_id: UUID,
    payload: dict[str, Any],
    kind: Literal["EVENT", "COMMAND", "REPLY"] = "EVENT",
    schema_version: int = 1,
    aggregate_version: int | None = None,
    correlation_id: UUID | None = None,
    causation_id: UUID | None = None,
    traceparent: str | None = None,
    message_id: UUID | None = None,
) -> UUID:
    """Persist a RABBITMQ-channel Outbox row in the caller's active local transaction."""
    envelope = build_envelope(
        event_type=event_type,
        producer=producer,
        aggregate_id=aggregate_id,
        payload=payload,
        kind=kind,
        schema_version=schema_version,
        aggregate_version=aggregate_version,
        correlation_id=correlation_id,
        causation_id=causation_id,
        traceparent=traceparent,
        message_id=message_id,
    )
    row = outbox_model(
        event_id=envelope.message_id,
        trace_id=envelope.correlation_id,
        channel="RABBITMQ",
        routing_key=routing_key,
        event_type=event_type,
        payload=envelope.model_dump(mode="json"),
        status="PENDING",
    )
    session.add(row)
    return envelope.message_id


async def declare_service_queue(
    channel: AbstractChannel,
    *,
    queue_name: str,
    exchange_name: str,
    routing_keys: tuple[str, ...] | list[str],
    dlq_name: str | None = None,
) -> tuple[Any, Any]:
    """Declare a durable service queue paired with a dedicated durable *.dlq on bt3.dlx."""
    dlq_target = dlq_name or f"{queue_name}.dlq"
    dlx = await channel.declare_exchange(DLX_EXCHANGE, ExchangeType.DIRECT, durable=True)
    dlq = await channel.declare_queue(dlq_target, durable=True)
    await dlq.bind(dlx, routing_key=dlq_target)

    queue = await channel.declare_queue(
        queue_name,
        durable=True,
        arguments={
            "x-dead-letter-exchange": DLX_EXCHANGE,
            "x-dead-letter-routing-key": dlq_target,
        },
    )
    exchange_type = ExchangeType.DIRECT if exchange_name == COMMANDS_EXCHANGE else ExchangeType.TOPIC
    exchange = await channel.declare_exchange(exchange_name, exchange_type, durable=True)
    for key in routing_keys:
        await queue.bind(exchange, routing_key=key)
    return queue, dlq


async def declare_bt3_topology(channel: AbstractChannel) -> dict[str, AbstractExchange]:
    """Idempotently declare frozen BT3 4-service durable exchanges and service queues."""
    events = await channel.declare_exchange(EVENTS_EXCHANGE, ExchangeType.TOPIC, durable=True)
    commands = await channel.declare_exchange(COMMANDS_EXCHANGE, ExchangeType.DIRECT, durable=True)
    dlx = await channel.declare_exchange(DLX_EXCHANGE, ExchangeType.DIRECT, durable=True)
    await declare_service_queue(
        channel,
        queue_name=INVENTORY_PROJECTIONS_QUEUE,
        exchange_name=EVENTS_EXCHANGE,
        routing_keys=INVENTORY_PROJECTIONS_ROUTING_KEYS,
        dlq_name=INVENTORY_PROJECTIONS_DLQ,
    )
    await declare_service_queue(
        channel,
        queue_name=INVENTORY_COMMANDS_QUEUE,
        exchange_name=COMMANDS_EXCHANGE,
        routing_keys=INVENTORY_COMMANDS_ROUTING_KEYS,
        dlq_name=INVENTORY_COMMANDS_DLQ,
    )
    await declare_service_queue(
        channel,
        queue_name=ORDER_REPLIES_QUEUE,
        exchange_name=EVENTS_EXCHANGE,
        routing_keys=ORDER_REPLIES_ROUTING_KEYS,
        dlq_name=ORDER_REPLIES_DLQ,
    )
    await declare_service_queue(
        channel,
        queue_name=ORDER_FLASH_ORDERS_QUEUE,
        exchange_name=EVENTS_EXCHANGE,
        routing_keys=ORDER_FLASH_ORDERS_ROUTING_KEYS,
        dlq_name=ORDER_FLASH_ORDERS_DLQ,
    )
    await declare_service_queue(
        channel,
        queue_name=INVENTORY_FLASH_REPLIES_QUEUE,
        exchange_name=EVENTS_EXCHANGE,
        routing_keys=INVENTORY_FLASH_REPLIES_ROUTING_KEYS,
        dlq_name=INVENTORY_FLASH_REPLIES_DLQ,
    )
    return {
        EVENTS_EXCHANGE: events,
        COMMANDS_EXCHANGE: commands,
        DLX_EXCHANGE: dlx,
    }


class RabbitMQPublisher:
    """Reliable RabbitMQ publisher enforcing Publisher Confirms + mandatory=True routing detection."""

    def __init__(
        self,
        amqp_url: str,
        *,
        publish_timeout: float = DEFAULT_PUBLISH_TIMEOUT,
        declare_topology: bool = True,
    ) -> None:
        self._amqp_url = amqp_url
        self._publish_timeout = publish_timeout
        self._declare_topology = declare_topology
        self._connection: AbstractConnection | None = None
        self._channel: AbstractChannel | None = None
        self._exchanges: dict[str, AbstractExchange] = {}
        self._lock = asyncio.Lock()

    async def _ensure_ready(self) -> tuple[AbstractChannel, dict[str, AbstractExchange]]:
        if (
            self._connection is not None
            and not self._connection.is_closed
            and self._channel is not None
            and not self._channel.is_closed
        ):
            return self._channel, self._exchanges

        await self.close()
        try:
            async with asyncio.timeout(self._publish_timeout):
                conn = await aio_pika.connect(self._amqp_url, timeout=self._publish_timeout)
                # Critical: publisher_confirms=True + on_return_raises=True guarantees basic.return
                # raises PublishError/DeliveryError before confirm resolves, so unroutable messages
                # can NEVER be misclassified as PUBLISHED.
                ch = await conn.channel(publisher_confirms=True, on_return_raises=True)
                if self._declare_topology:
                    exchanges = await declare_bt3_topology(ch)
                else:
                    exchanges = {
                        EVENTS_EXCHANGE: await ch.declare_exchange(EVENTS_EXCHANGE, ExchangeType.TOPIC, durable=True),
                        COMMANDS_EXCHANGE: await ch.declare_exchange(COMMANDS_EXCHANGE, ExchangeType.DIRECT, durable=True),
                        DLX_EXCHANGE: await ch.declare_exchange(DLX_EXCHANGE, ExchangeType.DIRECT, durable=True),
                    }
        except Exception as err:
            await self.close()
            raise PublishConfirmError(f"RabbitMQ connect/channel setup failed: {type(err).__name__}") from err

        self._connection = conn
        self._channel = ch
        self._exchanges = exchanges
        return ch, exchanges

    async def close(self) -> None:
        ch, conn = self._channel, self._connection
        self._channel = None
        self._connection = None
        self._exchanges = {}
        if ch is not None and not ch.is_closed:
            try:
                await ch.close()
            except Exception:
                pass
        if conn is not None and not conn.is_closed:
            try:
                await conn.close()
            except Exception:
                pass

    async def publish_envelope(
        self,
        envelope: MessageEnvelope,
        *,
        routing_key: str,
        exchange_name: str | None = None,
        headers: dict[str, Any] | None = None,
        timeout: float | None = None,
    ) -> None:
        """Publish a persistent JSON envelope with Publisher Confirm + mandatory=True."""
        target_exchange = exchange_name or exchange_for_kind(envelope.kind)
        body = envelope.model_dump_json().encode("utf-8")
        msg_headers = dict(headers or {})
        if envelope.traceparent:
            msg_headers.setdefault("traceparent", envelope.traceparent)
        message = Message(
            body=body,
            content_type="application/json",
            content_encoding="utf-8",
            delivery_mode=DeliveryMode.PERSISTENT,
            message_id=str(envelope.message_id),
            correlation_id=str(envelope.correlation_id),
            type=envelope.type,
            app_id=envelope.producer,
            timestamp=envelope.occurred_at,
            headers=msg_headers or None,
        )
        effective_timeout = self._publish_timeout if timeout is None else timeout
        async with self._lock:
            ch, exchanges = await self._ensure_ready()
            exchange = exchanges.get(target_exchange)
            if exchange is None:
                exchange = await ch.get_exchange(target_exchange, ensure=True)
                exchanges[target_exchange] = exchange
            try:
                async with asyncio.timeout(effective_timeout):
                    confirm = await exchange.publish(
                        message,
                        routing_key=routing_key,
                        mandatory=True,
                        timeout=effective_timeout,
                    )
            except (PublishError, DeliveryError) as err:
                raise UnroutableMessageError(
                    f"Message {envelope.message_id} unroutable on {target_exchange}/{routing_key}"
                ) from err
            except (TimeoutError, AMQPError, OSError, RuntimeError) as err:
                await self.close()
                raise PublishConfirmError(
                    f"Publish confirm failed for {envelope.message_id}: {type(err).__name__}"
                ) from err

            if not isinstance(confirm, pamqp_commands.Basic.Ack):
                await self.close()
                raise PublishConfirmError(
                    f"Broker did not return Basic.Ack for {envelope.message_id}: {type(confirm).__name__}"
                )


@dataclass(frozen=True)
class RabbitMQOutboxClaim:
    event_id: UUID
    token: UUID
    routing_key: str
    event_type: str
    payload: dict[str, Any]
    attempts: int


class RabbitMQOutboxRelay:
    """Short-transaction SKIP LOCKED Outbox relay strictly for channel='RABBITMQ'.

    Transitions:
      PENDING -> PUBLISHED (with published_at set, claim_token NULL; terminal for relay!)
      PENDING -> PENDING (with exponential backoff) -> FAILED (when attempts exhausted)

    Never interferes with channel='LOCAL_CELERY' rows.
    """

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        outbox_model: type[Any],
        publisher: RabbitMQPublisher,
        *,
        service_name: str,
        claim_lease: timedelta = DEFAULT_CLAIM_LEASE,
        max_attempts: int = DEFAULT_MAX_OUTBOX_ATTEMPTS,
        backoff_base_seconds: float = 1.0,
        max_backoff_seconds: float = 300.0,
    ) -> None:
        self._sessions = sessions
        self._model = outbox_model
        self._publisher = publisher
        self._service_name = service_name
        self._claim_lease = claim_lease
        self._max_attempts = max_attempts
        self._backoff_base = backoff_base_seconds
        self._max_backoff = max_backoff_seconds

    async def claim_next(self) -> RabbitMQOutboxClaim | None:
        model = self._model
        async with self._sessions.begin() as session:
            due = (
                select(model)
                .where(
                    model.channel == literal_column("'RABBITMQ'"),
                    model.status == literal_column("'PENDING'"),
                    model.available_at <= func.statement_timestamp(),
                )
                .order_by(model.available_at, model.event_id)
                .limit(1)
                .with_for_update(skip_locked=True)
            )
            event = (await session.execute(due)).scalar_one_or_none()
            if event is None:
                return None
            if event.attempts >= self._max_attempts:
                event.status = "FAILED"
                event.claim_token = None
                event.last_error = (event.last_error or "attempts_exhausted")[:32]
                return None
            if not event.routing_key:
                event.status = "FAILED"
                event.claim_token = None
                event.last_error = "missing_routing_key"
                return None
            token = uuid4()
            event.claim_token = token
            event.attempts += 1
            event.available_at = func.clock_timestamp() + self._claim_lease
            return RabbitMQOutboxClaim(
                event_id=event.event_id,
                token=token,
                routing_key=event.routing_key,
                event_type=event.event_type,
                payload=dict(event.payload),
                attempts=int(event.attempts),
            )

    async def _finalize_claim(
        self,
        claim: RabbitMQOutboxClaim,
        *,
        published: bool,
        error_code: str | None = None,
        permanent: bool = False,
    ) -> None:
        model = self._model
        async with self._sessions.begin() as session:
            stmt = (
                select(model)
                .where(
                    model.event_id == claim.event_id,
                    model.claim_token == claim.token,
                    model.status == "PENDING",
                )
                .with_for_update()
            )
            event = (await session.execute(stmt)).scalar_one_or_none()
            if event is None:
                return
            if published:
                event.status = "PUBLISHED"
                event.published_at = func.clock_timestamp()
                event.claim_token = None
                event.last_error = None
                return

            reason = (error_code or "publish_failed")[:32]
            if permanent or event.attempts >= self._max_attempts:
                event.status = "FAILED"
                event.claim_token = None
                event.last_error = reason
                return

            delay = min(self._max_backoff, self._backoff_base * (2 ** max(0, event.attempts - 1)))
            event.claim_token = None
            event.last_error = reason
            event.available_at = func.clock_timestamp() + timedelta(seconds=delay)

    async def process_one(self) -> bool:
        """Claim and publish at most one due RABBITMQ outbox row. Returns True if work was attempted."""
        claim = await self.claim_next()
        if claim is None:
            return False

        try:
            envelope = MessageEnvelope.model_validate(claim.payload)
        except ValidationError:
            await self._finalize_claim(claim, published=False, error_code="invalid_envelope", permanent=True)
            BT3_OUTBOX_PUBLISHED.labels(self._service_name, "RABBITMQ", "invalid").inc()
            emit(
                "outbox.rabbitmq.invalid_envelope",
                service=self._service_name,
                event_id=claim.event_id,
                event_type=claim.event_type,
            )
            return True

        upstream_tp = safe_traceparent(envelope.traceparent)
        span_attrs = {
            "bt3.service": self._service_name,
            "bt3.event_id": str(envelope.message_id),
            "bt3.event_type": envelope.type,
            "bt3.routing_key": claim.routing_key,
            "bt3.order_uid": envelope.payload.get("order_uid"),
            "bt3.reservation_id": envelope.payload.get("reservation_id"),
            "bt3.flash_request_id": envelope.payload.get("request_uid"),
        }
        with start_span(
            f"outbox.publish {envelope.type}",
            service=self._service_name,
            kind=SpanKind.PRODUCER,
            parent_traceparent=upstream_tp,
            link_traceparent=upstream_tp,
            link_kind="outbox_relay",
            attributes=span_attrs,
        ):
            active_tp = current_traceparent() or upstream_tp
            publish_headers = {"traceparent": active_tp} if active_tp else None
            try:
                await self._publisher.publish_envelope(
                    envelope,
                    routing_key=claim.routing_key,
                    headers=publish_headers,
                )
            except UnroutableMessageError:
                await self._finalize_claim(claim, published=False, error_code="unroutable")
                BT3_OUTBOX_PUBLISHED.labels(self._service_name, "RABBITMQ", "unroutable").inc()
                emit(
                    "outbox.rabbitmq.unroutable",
                    service=self._service_name,
                    event_id=claim.event_id,
                    routing_key=claim.routing_key,
                    attempts=claim.attempts,
                )
            except PublishConfirmError as err:
                await self._finalize_claim(claim, published=False, error_code="publish_confirm_failed")
                BT3_OUTBOX_PUBLISHED.labels(self._service_name, "RABBITMQ", "confirm_failed").inc()
                emit(
                    "outbox.rabbitmq.publish_failed",
                    service=self._service_name,
                    event_id=claim.event_id,
                    routing_key=claim.routing_key,
                    attempts=claim.attempts,
                    error=type(err).__name__,
                )
            else:
                await self._finalize_claim(claim, published=True)
                BT3_OUTBOX_PUBLISHED.labels(self._service_name, "RABBITMQ", "published").inc()
                emit(
                    "outbox.rabbitmq.published",
                    service=self._service_name,
                    event_id=claim.event_id,
                    routing_key=claim.routing_key,
                    event_type=claim.event_type,
                    order_uid=envelope.payload.get("order_uid"),
                    reservation_id=envelope.payload.get("reservation_id"),
                )
        return True

    async def drain(self, *, max_batch: int = 50) -> int:
        processed = 0
        while processed < max_batch and await self.process_one():
            processed += 1
        return processed


async def replay_failed_outbox_event(
    sessions: async_sessionmaker[AsyncSession],
    outbox_model: type[Any],
    event_id: UUID,
    *,
    operator: str,
    reason: str,
) -> bool:
    """Authorized recovery: reset a FAILED RABBITMQ outbox row back to PENDING for immediate relay."""
    async with sessions.begin() as session:
        row = (
            await session.execute(
                select(outbox_model)
                .where(
                    outbox_model.event_id == event_id,
                    outbox_model.channel == "RABBITMQ",
                    outbox_model.status == "FAILED",
                )
                .with_for_update()
            )
        ).scalar_one_or_none()
        if row is None:
            return False
        row.status = "PENDING"
        row.attempts = 0
        row.claim_token = None
        row.last_error = None
        row.available_at = func.clock_timestamp()
    emit("outbox.rabbitmq.replayed", event_id=event_id, operator=operator, reason=reason)
    return True


InboxHandler = Callable[[AsyncSession, MessageEnvelope], Awaitable[None]]


class TransactionalInboxConsumer:
    """RabbitMQ consumer guaranteeing transactional Inbox dedup + business commit BEFORE basic.ack.

    Guarantees (V2 Contract Section 3.3):
    - Inbox PK (consumer, message_id) insert and business writes commit in ONE PG transaction.
    - RabbitMQ basic.ack is sent ONLY AFTER PG transaction commit succeeds.
    - Same (consumer, message_id) + identical payload_hash -> idempotent skip + ACK.
    - Same (consumer, message_id) + DIFFERENT payload_hash -> critical alert + reject to DLQ.
    - Malformed envelope / PermanentMessageError -> immediate reject(requeue=False) to *.dlq.
    - Transient handler error -> PG rollback + bounded exponential backoff retry -> *.dlq on exhaustion.
    """

    def __init__(
        self,
        *,
        amqp_url: str,
        queue_name: str,
        exchange_name: str,
        routing_keys: tuple[str, ...] | list[str],
        consumer_name: str,
        sessions: async_sessionmaker[AsyncSession],
        inbox_model: type[Any],
        handler: InboxHandler,
        service_name: str,
        dlq_name: str | None = None,
        prefetch_count: int = 16,
        max_retries: int = 4,
        retry_base_seconds: float = 0.25,
        max_retry_delay_seconds: float = 10.0,
        on_after_commit_before_ack: Callable[[MessageEnvelope], Awaitable[None]] | None = None,
    ) -> None:
        self._amqp_url = amqp_url
        self._queue_name = queue_name
        self._exchange_name = exchange_name
        self._routing_keys = tuple(routing_keys)
        self._dlq_name = dlq_name or f"{queue_name}.dlq"
        self._consumer_name = consumer_name
        self._sessions = sessions
        self._inbox_model = inbox_model
        self._handler = handler
        self._service_name = service_name
        self._prefetch_count = prefetch_count
        self._max_retries = max_retries
        self._retry_base = retry_base_seconds
        self._max_retry_delay = max_retry_delay_seconds
        self._on_after_commit_before_ack = on_after_commit_before_ack

    async def process_incoming(
        self,
        message: AbstractIncomingMessage,
        *,
        retry_channel: AbstractChannel,
    ) -> str:
        """Process one AMQP delivery with transactional Inbox and manual ACK/DLQ."""
        try:
            raw = json.loads(message.body.decode("utf-8"))
            envelope = MessageEnvelope.model_validate(raw)
        except (UnicodeDecodeError, json.JSONDecodeError, ValidationError) as err:
            BT3_INBOX_CONSUMED.labels(self._service_name, self._consumer_name, "dlq").inc()
            emit(
                "inbox.malformed",
                service=self._service_name,
                consumer=self._consumer_name,
                error=type(err).__name__,
            )
            await message.reject(requeue=False)
            return "malformed_dlq"

        hdr_tp = None
        if message.headers and isinstance(message.headers.get("traceparent"), (str, bytes)):
            raw_tp = message.headers.get("traceparent")
            hdr_tp = raw_tp.decode("utf-8", errors="ignore") if isinstance(raw_tp, bytes) else raw_tp
        upstream_tp = safe_traceparent(hdr_tp) or safe_traceparent(envelope.traceparent)
        payload_hash = canonical_payload_hash(envelope.payload)
        table = self._inbox_model.__table__
        duplicate_outcome: str | None = None

        with start_span(
            f"inbox.consume {self._consumer_name} {envelope.type}",
            service=self._service_name,
            kind=SpanKind.CONSUMER,
            parent_traceparent=upstream_tp,
            link_traceparent=upstream_tp,
            link_kind="rabbitmq_inbox",
            attributes={
                "bt3.service": self._service_name,
                "bt3.consumer": self._consumer_name,
                "bt3.event_id": str(envelope.message_id),
                "bt3.event_type": envelope.type,
                "bt3.order_uid": envelope.payload.get("order_uid"),
                "bt3.reservation_id": envelope.payload.get("reservation_id"),
                "bt3.flash_request_id": envelope.payload.get("request_uid"),
            },
        ):
            active_tp = current_traceparent() or upstream_tp
            tp_token = traceparent_var.set(active_tp)
            tid_token = trace_id_var.set(envelope.correlation_id)
            try:
                async with self._sessions.begin() as session:
                    stmt = (
                        pg_insert(table)
                        .values(
                            consumer=self._consumer_name,
                            message_id=envelope.message_id,
                            message_type=envelope.type,
                            payload_hash=payload_hash,
                        )
                        .on_conflict_do_nothing(index_elements=[table.c.consumer, table.c.message_id])
                        .returning(table.c.message_id)
                    )
                    inserted = (await session.execute(stmt)).scalar_one_or_none()
                    if inserted is None:
                        existing_hash = (
                            await session.execute(
                                select(table.c.payload_hash).where(
                                    table.c.consumer == self._consumer_name,
                                    table.c.message_id == envelope.message_id,
                                )
                            )
                        ).scalar_one_or_none()
                        if existing_hash == payload_hash:
                            duplicate_outcome = "duplicate_skipped"
                        else:
                            duplicate_outcome = "payload_mismatch"
                    else:
                        await self._handler(session, envelope)
            except PermanentMessageError as err:
                BT3_INBOX_CONSUMED.labels(self._service_name, self._consumer_name, "dlq").inc()
                emit(
                    "inbox.permanent_error",
                    service=self._service_name,
                    consumer=self._consumer_name,
                    message_id=envelope.message_id,
                    message_type=envelope.type,
                    error=str(err),
                )
                await message.reject(requeue=False)
                return "permanent_dlq"
            except Exception as err:
                headers = dict(message.headers or {})
                retry_count = int(headers.get("x-bt3-retry", 0))
                if retry_count < self._max_retries:
                    delay = min(self._max_retry_delay, self._retry_base * (2**retry_count))
                    BT3_INBOX_CONSUMED.labels(self._service_name, self._consumer_name, "retried").inc()
                    emit(
                        "inbox.retry_scheduled",
                        service=self._service_name,
                        consumer=self._consumer_name,
                        message_id=envelope.message_id,
                        message_type=envelope.type,
                        retry=retry_count + 1,
                        delay_seconds=delay,
                        error=type(err).__name__,
                    )
                    if delay > 0:
                        await asyncio.sleep(delay)
                    headers["x-bt3-retry"] = retry_count + 1
                    retry_msg = Message(
                        body=message.body,
                        content_type=message.content_type or "application/json",
                        content_encoding=message.content_encoding or "utf-8",
                        delivery_mode=DeliveryMode.PERSISTENT,
                        message_id=str(envelope.message_id),
                        correlation_id=str(envelope.correlation_id),
                        type=envelope.type,
                        app_id=envelope.producer,
                        headers=headers,
                    )
                    try:
                        confirm = await retry_channel.default_exchange.publish(
                            retry_msg,
                            routing_key=self._queue_name,
                            mandatory=True,
                            timeout=DEFAULT_PUBLISH_TIMEOUT,
                        )
                        if not isinstance(confirm, pamqp_commands.Basic.Ack):
                            raise PublishConfirmError("Retry republish not ACKed")
                    except Exception:
                        await message.nack(requeue=True)
                        return "retry_requeue"
                    await message.ack()
                    return "retried"

                BT3_INBOX_CONSUMED.labels(self._service_name, self._consumer_name, "dlq").inc()
                emit(
                    "inbox.dead_lettered",
                    service=self._service_name,
                    consumer=self._consumer_name,
                    message_id=envelope.message_id,
                    message_type=envelope.type,
                    retries=retry_count,
                    error=type(err).__name__,
                )
                await message.reject(requeue=False)
                return "exhausted_dlq"
            finally:
                trace_id_var.reset(tid_token)
                traceparent_var.reset(tp_token)

            if duplicate_outcome == "duplicate_skipped":
                BT3_INBOX_CONSUMED.labels(self._service_name, self._consumer_name, "duplicate").inc()
                emit(
                    "inbox.duplicate_skipped",
                    service=self._service_name,
                    consumer=self._consumer_name,
                    message_id=envelope.message_id,
                    message_type=envelope.type,
                )
                await message.ack()
                return "duplicate_skipped"

            if duplicate_outcome == "payload_mismatch":
                BT3_INBOX_CONSUMED.labels(self._service_name, self._consumer_name, "payload_mismatch").inc()
                logger.critical(
                    "Inbox payload mismatch for consumer=%s message_id=%s type=%s -> routing to DLQ",
                    self._consumer_name,
                    envelope.message_id,
                    envelope.type,
                )
                emit(
                    "inbox.payload_mismatch",
                    service=self._service_name,
                    consumer=self._consumer_name,
                    message_id=envelope.message_id,
                    message_type=envelope.type,
                )
                await message.reject(requeue=False)
                return "payload_mismatch_dlq"

            # Transaction has committed cleanly; optional fault-injection hook runs BEFORE basic.ack.
            if self._on_after_commit_before_ack is not None:
                await self._on_after_commit_before_ack(envelope)

            await message.ack()
            BT3_INBOX_CONSUMED.labels(self._service_name, self._consumer_name, "processed").inc()
            emit(
                "inbox.processed",
                service=self._service_name,
                consumer=self._consumer_name,
                message_id=envelope.message_id,
                message_type=envelope.type,
                order_uid=envelope.payload.get("order_uid"),
                reservation_id=envelope.payload.get("reservation_id"),
            )
            return "processed"

    async def consume_once(self, *, timeout: float = 2.0) -> str | None:
        """Consume at most one message from the bound queue (useful for deterministic tests)."""
        conn = await aio_pika.connect(self._amqp_url, timeout=DEFAULT_PUBLISH_TIMEOUT)
        try:
            consume_ch = await conn.channel(publisher_confirms=False)
            await consume_ch.set_qos(prefetch_count=1)
            retry_ch = await conn.channel(publisher_confirms=True, on_return_raises=True)
            queue, _ = await declare_service_queue(
                consume_ch,
                queue_name=self._queue_name,
                exchange_name=self._exchange_name,
                routing_keys=self._routing_keys,
                dlq_name=self._dlq_name,
            )
            try:
                async with asyncio.timeout(timeout):
                    message = await queue.get(no_ack=False, fail=False)
            except TimeoutError:
                return None
            if message is None:
                return None
            return await self.process_incoming(message, retry_channel=retry_ch)
        finally:
            await conn.close()

    async def run_forever(self, stop: asyncio.Event) -> None:
        """Run a resilient reconnect loop consuming messages until stop is set."""
        backoff = 0.5
        while not stop.is_set():
            conn: AbstractConnection | None = None
            try:
                conn = await aio_pika.connect(self._amqp_url, timeout=DEFAULT_PUBLISH_TIMEOUT)
                consume_ch = await conn.channel(publisher_confirms=False)
                await consume_ch.set_qos(prefetch_count=self._prefetch_count)
                retry_ch = await conn.channel(publisher_confirms=True, on_return_raises=True)
                queue, _ = await declare_service_queue(
                    consume_ch,
                    queue_name=self._queue_name,
                    exchange_name=self._exchange_name,
                    routing_keys=self._routing_keys,
                    dlq_name=self._dlq_name,
                )
                backoff = 0.5
                emit(
                    "inbox.consumer.connected",
                    service=self._service_name,
                    consumer=self._consumer_name,
                    queue=self._queue_name,
                )
                async with queue.iterator() as queue_iter:
                    async def _close_on_stop() -> None:
                        await stop.wait()
                        try:
                            await queue_iter.close()
                        except Exception:
                            pass

                    stop_watcher = asyncio.create_task(_close_on_stop())
                    try:
                        async for message in queue_iter:
                            # Complete processing & ACK of this already-pulled message even if stop arrives mid-flight.
                            await self.process_incoming(message, retry_channel=retry_ch)
                            if stop.is_set():
                                break
                    finally:
                        stop_watcher.cancel()
                        await asyncio.gather(stop_watcher, return_exceptions=True)
                if stop.is_set():
                    emit(
                        "inbox.consumer.stopped",
                        service=self._service_name,
                        consumer=self._consumer_name,
                        queue=self._queue_name,
                    )
                else:
                    # Broker or channel closed cleanly; brief pause before reconnect to avoid tight spin.
                    try:
                        await asyncio.wait_for(stop.wait(), timeout=backoff)
                    except TimeoutError:
                        pass
                    backoff = min(10.0, backoff * 2)
            except asyncio.CancelledError:
                raise
            except Exception as err:
                logger.warning(
                    "Inbox consumer %s disconnected (%s); reconnecting in %.1fs",
                    self._consumer_name,
                    type(err).__name__,
                    backoff,
                )
                try:
                    await asyncio.wait_for(stop.wait(), timeout=backoff)
                except TimeoutError:
                    pass
                backoff = min(10.0, backoff * 2)
            finally:
                if conn is not None and not conn.is_closed:
                    try:
                        await conn.close()
                    except Exception:
                        pass


async def get_queue_message_count(amqp_url: str, queue_name: str) -> int:
    """Return current ready message count on an existing durable queue."""
    conn = await aio_pika.connect(amqp_url, timeout=DEFAULT_PUBLISH_TIMEOUT)
    try:
        ch = await conn.channel(publisher_confirms=False)
        q = await ch.declare_queue(queue_name, passive=True)
        return int(q.declaration_result.message_count or 0)
    finally:
        await conn.close()


ALL_BT3_ACTIVE_QUEUES = (
    INVENTORY_PROJECTIONS_QUEUE,
    INVENTORY_COMMANDS_QUEUE,
    INVENTORY_FLASH_REPLIES_QUEUE,
    ORDER_REPLIES_QUEUE,
    ORDER_FLASH_ORDERS_QUEUE,
)
ALL_BT3_DLQ_QUEUES = (
    INVENTORY_PROJECTIONS_DLQ,
    INVENTORY_COMMANDS_DLQ,
    INVENTORY_FLASH_REPLIES_DLQ,
    ORDER_REPLIES_DLQ,
    ORDER_FLASH_ORDERS_DLQ,
)


async def export_rabbitmq_queue_metrics(
    amqp_url: str,
    *,
    active_queues: tuple[str, ...] = ALL_BT3_ACTIVE_QUEUES,
    dlq_queues: tuple[str, ...] = ALL_BT3_DLQ_QUEUES,
) -> dict[str, int]:
    """Passive-declare BT3 queues once per scan to update low-cardinality queue/DLQ Prometheus gauges."""
    depths: dict[str, int] = {}
    async with asyncio.timeout(5.0):
        conn = await aio_pika.connect(amqp_url, timeout=3.0)
        try:
            ch = await conn.channel(publisher_confirms=False)
            for q_name in active_queues:
                if conn.is_closed:
                    break
                try:
                    q = await ch.declare_queue(q_name, passive=True)
                    cnt = int(q.declaration_result.message_count or 0)
                except AMQPError:
                    if conn.is_closed:
                        break
                    cnt = 0
                    ch = await conn.channel(publisher_confirms=False)
                BT3_RABBITMQ_QUEUE_MESSAGES.labels(q_name).set(cnt)
                depths[q_name] = cnt
            for q_name in dlq_queues:
                if conn.is_closed:
                    break
                try:
                    q = await ch.declare_queue(q_name, passive=True)
                    cnt = int(q.declaration_result.message_count or 0)
                except AMQPError:
                    if conn.is_closed:
                        break
                    cnt = 0
                    ch = await conn.channel(publisher_confirms=False)
                BT3_RABBITMQ_DLQ_MESSAGES.labels(q_name).set(cnt)
                depths[q_name] = cnt
        finally:
            if not conn.is_closed:
                try:
                    await conn.close()
                except Exception:
                    pass
    return depths


async def scan_outbox_backlog(
    sessions: async_sessionmaker[AsyncSession],
    outbox_model: type[Any],
    *,
    service_name: str,
    channels: tuple[str, ...] = ("RABBITMQ", "LOCAL_CELERY"),
) -> dict[str, tuple[int, float]]:
    """Scan PENDING/DELIVERED outbox count and oldest age per channel and update Prometheus gauges."""
    stats: dict[str, tuple[int, float]] = {ch: (0, 0.0) for ch in channels}
    async with sessions() as session:
        rows = (
            await session.execute(
                select(
                    outbox_model.channel,
                    func.count(),
                    func.extract("epoch", func.clock_timestamp() - func.min(outbox_model.created_at)),
                )
                .where(outbox_model.status.in_(("PENDING", "DELIVERED")))
                .group_by(outbox_model.channel)
            )
        ).all()
    for channel, cnt, age in rows:
        ch_name = str(channel)
        if ch_name in stats:
            stats[ch_name] = (int(cnt or 0), max(0.0, float(age or 0.0)))
    for ch_name, (cnt, age) in stats.items():
        BT3_OUTBOX_PENDING.labels(service_name, ch_name).set(cnt)
        BT3_OUTBOX_OLDEST_AGE.labels(service_name, ch_name).set(age)
    return stats


async def replay_dlq_messages(
    amqp_url: str,
    *,
    dlq_name: str,
    target_queue: str | None = None,
    target_exchange: str | None = None,
    target_routing_key: str | None = None,
    max_count: int = 100,
    operator: str,
    reason: str,
) -> int:
    """Authorized DLQ replay preserving original message_id and resetting x-bt3-retry.

    Either target_queue (republishes via default exchange directly to the service queue)
    or (target_exchange + target_routing_key) must be provided.
    """
    if not target_queue and not (target_exchange and target_routing_key):
        raise ValueError("Provide either target_queue or (target_exchange and target_routing_key)")

    replayed = 0
    conn = await aio_pika.connect(amqp_url, timeout=DEFAULT_PUBLISH_TIMEOUT)
    try:
        read_ch = await conn.channel(publisher_confirms=False)
        pub_ch = await conn.channel(publisher_confirms=True, on_return_raises=True)
        dlq = await read_ch.declare_queue(dlq_name, passive=True)
        exchange = (
            pub_ch.default_exchange
            if target_queue
            else await pub_ch.get_exchange(target_exchange or EVENTS_EXCHANGE, ensure=True)
        )
        routing_key = target_queue or (target_routing_key or "")

        while replayed < max_count:
            msg = await dlq.get(no_ack=False, fail=False)
            if msg is None:
                break
            headers = {k: v for k, v in (msg.headers or {}).items() if k not in {"x-death", "x-first-death-exchange", "x-first-death-queue", "x-first-death-reason"}}
            headers["x-bt3-retry"] = 0
            headers["x-bt3-replayed-by"] = operator
            headers["x-bt3-replay-reason"] = reason
            out_msg = Message(
                body=msg.body,
                content_type=msg.content_type or "application/json",
                content_encoding=msg.content_encoding or "utf-8",
                delivery_mode=DeliveryMode.PERSISTENT,
                message_id=msg.message_id,
                correlation_id=msg.correlation_id,
                type=msg.type,
                app_id=msg.app_id,
                headers=headers,
            )
            try:
                confirm = await exchange.publish(
                    out_msg,
                    routing_key=routing_key,
                    mandatory=True,
                    timeout=DEFAULT_PUBLISH_TIMEOUT,
                )
                if not isinstance(confirm, pamqp_commands.Basic.Ack):
                    raise PublishConfirmError("DLQ replay publish not ACKed")
            except Exception:
                await msg.nack(requeue=True)
                raise
            await msg.ack()
            replayed += 1
            emit(
                "dlq.replayed",
                dlq=dlq_name,
                message_id=msg.message_id,
                target=routing_key,
                operator=operator,
                reason=reason,
            )
    finally:
        await conn.close()
    return replayed
