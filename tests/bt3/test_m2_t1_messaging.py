"""BT3-M2-T1 verification: RabbitMQ topology, Publisher Confirms, mandatory=True unroutable
detection, dual-channel Outbox, transactional Inbox, retries, DLQ, and fault recovery.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import time
from uuid import uuid4

import httpx
from pydantic import ValidationError
import pytest

ROOT = Path(__file__).resolve().parents[2]
LIBS = ROOT / "libs"
if str(LIBS) not in sys.path:
    sys.path.insert(0, str(LIBS))

from bt_common.messaging import (  # noqa: E402
    COMMANDS_EXCHANGE,
    EVENTS_EXCHANGE,
    MessageEnvelope,
    build_envelope,
    canonical_payload_hash,
    exchange_for_kind,
)

WSL = ["wsl.exe", "-d", "Ubuntu-24.04", "-u", "root", "--exec"]
GATEWAY_URL = os.environ.get("BT3_GATEWAY_URL", "http://127.0.0.1:18180")


def _run(cmd: list[str], *, check: bool = True, input_text: str | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        input=input_text,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
        check=check,
    )


def _rabbitmq_live() -> bool:
    try:
        res = _run(
            [*WSL, "docker", "inspect", "-f", "{{.State.Health.Status}}", "booktrade-bt3-rabbitmq-1"],
            check=False,
        )
        return res.returncode == 0 and res.stdout.strip() == "healthy"
    except Exception:
        return False


def _exec_in_catalog_worker(py_code: str) -> dict:
    res = _run(
        [*WSL, "docker", "exec", "-i", "booktrade-bt3-catalog-worker-1", "python", "-"],
        input_text=py_code,
        check=False,
    )
    assert res.returncode == 0, f"Container script failed:\nSTDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}"
    lines = [line.strip() for line in res.stdout.splitlines() if line.strip()]
    assert lines, f"No output from container script. STDERR:\n{res.stderr}"
    return json.loads(lines[-1])


def _pg_exec(role: str, db: str, pw_var: str, sql: str, *, check: bool = True) -> subprocess.CompletedProcess[str]:
    script = (
        f'. /home/panda/.booktrade-bt3.env && '
        f'docker exec -i -e PGPASSWORD="${pw_var}" booktrade-bt3-postgres-1 '
        f'psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -U {role} -d {db} -t -A'
    )
    return _run([*WSL, "sh", "-c", script], input_text=sql, check=check)


# ---- Unit tests (always run, no Docker needed) ----


def test_message_envelope_validation_and_canonical_hash():
    agg = uuid4()
    env = build_envelope(
        event_type="book.upserted.v1",
        producer="catalog",
        aggregate_id=agg,
        aggregate_version=3,
        payload={"b": 2, "a": {"z": 1, "y": "中文"}},
    )
    dumped = env.model_dump(mode="json")
    restored = MessageEnvelope.model_validate(dumped)
    assert restored.message_id == env.message_id
    assert restored.aggregate_id == agg
    assert restored.aggregate_version == 3
    assert exchange_for_kind("EVENT") == EVENTS_EXCHANGE
    assert exchange_for_kind("REPLY") == EVENTS_EXCHANGE
    assert exchange_for_kind("COMMAND") == COMMANDS_EXCHANGE

    # Canonical hash must be deterministic regardless of dict insertion order.
    h1 = canonical_payload_hash({"b": 2, "a": {"z": 1, "y": "中文"}})
    h2 = canonical_payload_hash({"a": {"y": "中文", "z": 1}, "b": 2})
    h3 = canonical_payload_hash({"a": {"y": "中文", "z": 2}, "b": 2})
    assert h1 == h2
    assert h1 != h3

    # Extra unknown envelope fields are rejected.
    with pytest.raises(ValidationError):
        MessageEnvelope.model_validate({**dumped, "unexpected_field": True})


# ---- Live RabbitMQ + PostgreSQL integration & fault-recovery tests ----


@pytest.mark.skipif(not _rabbitmq_live(), reason="booktrade-bt3-rabbitmq-1 is not running/healthy")
def test_dual_channel_outbox_mandatory_unroutable_and_replay():
    """Verify RABBITMQ vs LOCAL_CELERY isolation, mandatory=True Basic.Return detection, and Outbox replay."""
    script = r"""
import asyncio, json, os
from datetime import timedelta
from uuid import UUID, uuid4
import aio_pika
from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from bt_common.messaging import (
    EVENTS_EXCHANGE,
    RabbitMQOutboxRelay,
    RabbitMQPublisher,
    declare_service_queue,
    enqueue_rabbitmq_event,
    replay_failed_outbox_event,
)
from services.catalog.models import CatalogOutboxEvent

async def main():
    engine = create_async_engine(os.environ["DATABASE_URL"], pool_size=2, max_overflow=0)
    sessions = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    amqp_url = os.environ["RABBITMQ_URL"]
    tag = uuid4().hex[:8]
    q_dual = f"bt3.test.m2t1.dual.{tag}"
    rk_dual = f"test.m2t1.dual.{tag}.v1"
    rk_unroutable = f"test.m2t1.unroutable.{tag}.v1"
    q_recovered = f"bt3.test.m2t1.rec.{tag}"
    created_ids = []

    pub = RabbitMQPublisher(amqp_url, publish_timeout=3.0)
    conn = await aio_pika.connect(amqp_url, timeout=3.0)
    try:
        ch = await conn.channel()
        q_dual_obj, _ = await declare_service_queue(
            ch, queue_name=q_dual, exchange_name=EVENTS_EXCHANGE, routing_keys=[rk_dual]
        )

        # 1. Dual-channel isolation: enqueue 1 RABBITMQ row + 1 LOCAL_CELERY row in the same TX.
        async with sessions.begin() as session:
            rmq_id = enqueue_rabbitmq_event(
                session,
                CatalogOutboxEvent,
                routing_key=rk_dual,
                event_type=rk_dual,
                producer="catalog",
                aggregate_id=uuid4(),
                aggregate_version=1,
                payload={"tag": tag, "kind": "dual"},
            )
            local_ev = CatalogOutboxEvent(
                channel="LOCAL_CELERY",
                event_type="test.local.untouched",
                payload={"tag": tag},
                status="PENDING",
            )
            session.add(local_ev)
            await session.flush()
            local_id = local_ev.event_id
            created_ids.extend([rmq_id, local_id])

        relay = RabbitMQOutboxRelay(
            sessions,
            CatalogOutboxEvent,
            pub,
            service_name="catalog-test",
            max_attempts=2,
            backoff_base_seconds=0.05,
        )
        # Drain specifically until rmq_id is PUBLISHED (ignore any unrelated live rows).
        for _ in range(20):
            if not await relay.process_one():
                break

        async with sessions() as session:
            rmq_row = await session.get(CatalogOutboxEvent, rmq_id)
            local_row = await session.get(CatalogOutboxEvent, local_id)
            assert rmq_row.status == "PUBLISHED", f"Expected PUBLISHED, got {rmq_row.status}"
            assert rmq_row.published_at is not None
            assert rmq_row.claim_token is None
            assert rmq_row.attempts == 1
            assert local_row.status == "PENDING", "LOCAL_CELERY row must stay untouched by RabbitMQ relay"

            # Simulate >120s elapsed: PUBLISHED row must NEVER be re-claimed!
            await session.execute(
                update(CatalogOutboxEvent)
                .where(CatalogOutboxEvent.event_id == rmq_id)
                .values(available_at=func.clock_timestamp() - timedelta(seconds=300))
            )
            await session.commit()

        assert await relay.process_one() is False, "PUBLISHED event must never be re-claimed after 120s"
        got = await q_dual_obj.get(no_ack=False, fail=False)
        assert got is not None and got.message_id == str(rmq_id)
        await got.ack()
        assert await q_dual_obj.get(no_ack=False, fail=False) is None

        # 2. mandatory=True unroutable routing key -> Basic.Return -> NOT PUBLISHED -> FAILED -> replay!
        async with sessions.begin() as session:
            unroutable_id = enqueue_rabbitmq_event(
                session,
                CatalogOutboxEvent,
                routing_key=rk_unroutable,
                event_type=rk_unroutable,
                producer="catalog",
                aggregate_id=uuid4(),
                payload={"tag": tag, "kind": "unroutable"},
            )
            created_ids.append(unroutable_id)

        assert await relay.process_one() is True
        async with sessions() as session:
            u1 = await session.get(CatalogOutboxEvent, unroutable_id)
            assert u1.status == "PENDING"
            assert u1.published_at is None
            assert u1.last_error == "unroutable"
            assert u1.attempts == 1

        await asyncio.sleep(0.1)
        assert await relay.process_one() is True
        async with sessions() as session:
            u2 = await session.get(CatalogOutboxEvent, unroutable_id)
            assert u2.status == "FAILED"
            assert u2.published_at is None
            assert u2.claim_token is None
            assert u2.last_error == "unroutable"
            assert u2.attempts == 2

        # Bind queue for rk_unroutable, perform authorized Outbox replay, and verify PUBLISHED!
        q_rec_obj, _ = await declare_service_queue(
            ch, queue_name=q_recovered, exchange_name=EVENTS_EXCHANGE, routing_keys=[rk_unroutable]
        )
        replayed = await replay_failed_outbox_event(
            sessions, CatalogOutboxEvent, unroutable_id, operator="m2_test", reason="queue_bound_recovery"
        )
        assert replayed is True
        assert await relay.process_one() is True
        async with sessions() as session:
            u3 = await session.get(CatalogOutboxEvent, unroutable_id)
            assert u3.status == "PUBLISHED"
            assert u3.published_at is not None
            assert u3.last_error is None
        got_rec = await q_rec_obj.get(no_ack=False, fail=False)
        assert got_rec is not None and got_rec.message_id == str(unroutable_id)
        await got_rec.ack()

        print(json.dumps({"ok": True, "rmq_status": "PUBLISHED", "unroutable_replayed": True}))
    finally:
        try:
            ch2 = await conn.channel()
            for qn in (q_dual, f"{q_dual}.dlq", q_recovered, f"{q_recovered}.dlq"):
                try:
                    await ch2.queue_delete(qn)
                except Exception:
                    pass
        except Exception:
            pass
        await conn.close()
        await pub.close()
        async with sessions.begin() as session:
            if created_ids:
                await session.execute(delete(CatalogOutboxEvent).where(CatalogOutboxEvent.event_id.in_(created_ids)))
        await engine.dispose()

asyncio.run(main())
"""
    result = _exec_in_catalog_worker(script)
    assert result["ok"] is True


@pytest.mark.skipif(not _rabbitmq_live(), reason="booktrade-bt3-rabbitmq-1 is not running/healthy")
def test_transactional_inbox_dedup_mismatch_crashes_retry_and_dlq_replay():
    """Verify Inbox same-TX commit-before-ACK, dedup, mismatch->DLQ, pre/post-commit crash, malformed, retry->DLQ->replay."""
    script = r"""
import asyncio, json, os
from uuid import uuid4
import aio_pika
from aio_pika import DeliveryMode, Message
from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from bt_common.messaging import (
    EVENTS_EXCHANGE,
    RabbitMQPublisher,
    TransactionalInboxConsumer,
    build_envelope,
    declare_service_queue,
    get_queue_message_count,
    replay_dlq_messages,
)
from services.catalog.models import CatalogInboxMessage, CatalogTag

async def main():
    engine = create_async_engine(os.environ["DATABASE_URL"], pool_size=2, max_overflow=0)
    sessions = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    amqp_url = os.environ["RABBITMQ_URL"]
    tag = uuid4().hex[:8]
    q_name = f"bt3.test.m2t1.inbox.{tag}"
    dlq_name = f"{q_name}.dlq"
    rk = f"test.m2t1.inbox.{tag}.v1"
    consumer_name = f"test-inbox-{tag}"
    tag_prefix = f"m2t1-{tag}-"

    pub = RabbitMQPublisher(amqp_url, publish_timeout=3.0)
    conn = await aio_pika.connect(amqp_url, timeout=3.0)
    try:
        ch = await conn.channel(publisher_confirms=True, on_return_raises=True)
        await declare_service_queue(ch, queue_name=q_name, exchange_name=EVENTS_EXCHANGE, routing_keys=[rk], dlq_name=dlq_name)

        calls = {"count": 0, "fail_before_commit_once": False, "transient_failures_left": 0}

        async def handler(session: AsyncSession, env):
            calls["count"] += 1
            # Real PG side-effect in the SAME local transaction as inbox_messages!
            session.add(CatalogTag(name=f"{tag_prefix}{env.payload['label']}"))
            await session.flush()
            if calls["fail_before_commit_once"]:
                calls["fail_before_commit_once"] = False
                raise RuntimeError("simulated_crash_before_commit")
            if calls["transient_failures_left"] > 0:
                calls["transient_failures_left"] -= 1
                raise RuntimeError("simulated_transient_dependency_down")

        consumer = TransactionalInboxConsumer(
            amqp_url=amqp_url,
            queue_name=q_name,
            exchange_name=EVENTS_EXCHANGE,
            routing_keys=[rk],
            consumer_name=consumer_name,
            sessions=sessions,
            inbox_model=CatalogInboxMessage,
            handler=handler,
            service_name="catalog-test",
            dlq_name=dlq_name,
            max_retries=2,
            retry_base_seconds=0.05,
        )

        # 1. Normal processing: inbox + CatalogTag commit in ONE TX, then ACK.
        m1 = build_envelope(event_type=rk, producer="test", aggregate_id=uuid4(), payload={"label": "m1"})
        await pub.publish_envelope(m1, routing_key=rk)
        assert await consumer.consume_once(timeout=3.0) == "processed"
        assert calls["count"] == 1

        # 2. Duplicate delivery (same message_id + same payload_hash) -> idempotent skip, zero handler call.
        await pub.publish_envelope(m1, routing_key=rk)
        assert await consumer.consume_once(timeout=3.0) == "duplicate_skipped"
        assert calls["count"] == 1

        # 3. Same message_id + DIFFERENT payload_hash -> critical alert + routed to DLQ, zero handler call.
        m1_tampered = build_envelope(
            message_id=m1.message_id,
            event_type=rk,
            producer="test",
            aggregate_id=m1.aggregate_id,
            payload={"label": "m1-TAMPERED"},
        )
        await pub.publish_envelope(m1_tampered, routing_key=rk)
        assert await consumer.consume_once(timeout=3.0) == "payload_mismatch_dlq"
        assert calls["count"] == 1
        assert await get_queue_message_count(amqp_url, dlq_name) == 1

        # Drain that tampered message from DLQ so later DLQ count checks stay clean.
        dlq_ch = await conn.channel()
        dlq_q = await dlq_ch.declare_queue(dlq_name, passive=True)
        tampered_dlq_msg = await dlq_q.get(no_ack=False, fail=False)
        assert tampered_dlq_msg is not None and tampered_dlq_msg.message_id == str(m1.message_id)
        await tampered_dlq_msg.ack()

        # 4. Crash BEFORE PG commit -> BOTH inbox row and CatalogTag roll back; retry succeeds once!
        calls["fail_before_commit_once"] = True
        m2 = build_envelope(event_type=rk, producer="test", aggregate_id=uuid4(), payload={"label": "m2"})
        await pub.publish_envelope(m2, routing_key=rk)
        assert await consumer.consume_once(timeout=3.0) == "retried"
        # After rollback, neither inbox row nor m2 tag exists yet!
        async with sessions() as session:
            m2_inbox = (
                await session.execute(
                    select(CatalogInboxMessage).where(
                        CatalogInboxMessage.consumer == consumer_name,
                        CatalogInboxMessage.message_id == m2.message_id,
                    )
                )
            ).scalar_one_or_none()
            m2_tag = (
                await session.execute(select(CatalogTag).where(CatalogTag.name == f"{tag_prefix}m2"))
            ).scalar_one_or_none()
            assert m2_inbox is None and m2_tag is None
        # Retry delivery succeeds cleanly!
        assert await consumer.consume_once(timeout=3.0) == "processed"
        async with sessions() as session:
            m2_tag_after = (
                await session.execute(select(CatalogTag).where(CatalogTag.name == f"{tag_prefix}m2"))
            ).scalar_one_or_none()
            assert m2_tag_after is not None

        # 5. Crash AFTER PG commit BEFORE basic.ack -> channel closes unacked -> broker redelivers -> Inbox dedup skips!
        class CrashAfterCommit(Exception):
            pass

        async def crash_hook(_env):
            raise CrashAfterCommit("simulated_crash_after_commit_before_ack")

        crashing_consumer = TransactionalInboxConsumer(
            amqp_url=amqp_url,
            queue_name=q_name,
            exchange_name=EVENTS_EXCHANGE,
            routing_keys=[rk],
            consumer_name=consumer_name,
            sessions=sessions,
            inbox_model=CatalogInboxMessage,
            handler=handler,
            service_name="catalog-test",
            dlq_name=dlq_name,
            on_after_commit_before_ack=crash_hook,
        )
        m3 = build_envelope(event_type=rk, producer="test", aggregate_id=uuid4(), payload={"label": "m3"})
        await pub.publish_envelope(m3, routing_key=rk)
        before_m3_calls = calls["count"]
        try:
            await crashing_consumer.consume_once(timeout=3.0)
            raise AssertionError("Expected CrashAfterCommit")
        except CrashAfterCommit:
            pass
        # Closing connection without ACK forces RabbitMQ to redeliver m3; Inbox dedup must skip it!
        assert calls["count"] == before_m3_calls + 1
        assert await consumer.consume_once(timeout=3.0) == "duplicate_skipped"
        assert calls["count"] == before_m3_calls + 1

        # 6. Malformed JSON -> immediate DLQ without retry loop.
        ex = await ch.get_exchange(EVENTS_EXCHANGE, ensure=True)
        await ex.publish(
            Message(body=b"{not-valid-json", delivery_mode=DeliveryMode.PERSISTENT, message_id=str(uuid4())),
            routing_key=rk,
            mandatory=True,
        )
        assert await consumer.consume_once(timeout=3.0) == "malformed_dlq"
        assert await get_queue_message_count(amqp_url, dlq_name) == 1
        bad_msg = await dlq_q.get(no_ack=False, fail=False)
        assert bad_msg is not None
        await bad_msg.ack()

        # 7. Exhaust transient retries -> lands in DLQ -> authorized replay preserves message_id and succeeds!
        calls["transient_failures_left"] = 3  # initial + 2 retries = 3 failures -> exhausted_dlq
        m4 = build_envelope(event_type=rk, producer="test", aggregate_id=uuid4(), payload={"label": "m4"})
        await pub.publish_envelope(m4, routing_key=rk)
        assert await consumer.consume_once(timeout=3.0) == "retried"
        assert await consumer.consume_once(timeout=3.0) == "retried"
        assert await consumer.consume_once(timeout=3.0) == "exhausted_dlq"
        assert await get_queue_message_count(amqp_url, dlq_name) == 1

        # Dependency recovers (transient_failures_left is now 0). Replay from DLQ!
        replayed = await replay_dlq_messages(
            amqp_url,
            dlq_name=dlq_name,
            target_queue=q_name,
            operator="m2_test",
            reason="dependency_recovered",
        )
        assert replayed == 1
        assert await get_queue_message_count(amqp_url, dlq_name) == 0
        assert await consumer.consume_once(timeout=3.0) == "processed"

        async with sessions() as session:
            tag_count = (
                await session.execute(select(func.count(CatalogTag.uid)).where(CatalogTag.name.like(f"{tag_prefix}%")))
            ).scalar_one()
            inbox_count = (
                await session.execute(
                    select(func.count(CatalogInboxMessage.message_id)).where(
                        CatalogInboxMessage.consumer == consumer_name
                    )
                )
            ).scalar_one()
        assert tag_count == 4, f"Expected exactly 4 committed tags (m1..m4), got {tag_count}"
        assert inbox_count == 4, f"Expected exactly 4 inbox rows (m1..m4), got {inbox_count}"
        assert await get_queue_message_count(amqp_url, q_name) == 0

        print(json.dumps({"ok": True, "committed_tags": tag_count, "inbox_rows": inbox_count}))
    finally:
        try:
            ch_clean = await conn.channel()
            for qn in (q_name, dlq_name):
                try:
                    await ch_clean.queue_delete(qn)
                except Exception:
                    pass
        except Exception:
            pass
        await conn.close()
        await pub.close()
        async with sessions.begin() as session:
            await session.execute(delete(CatalogTag).where(CatalogTag.name.like(f"{tag_prefix}%")))
            await session.execute(delete(CatalogInboxMessage).where(CatalogInboxMessage.consumer == consumer_name))
        await engine.dispose()

asyncio.run(main())
"""
    result = _exec_in_catalog_worker(script)
    assert result["ok"] is True
    assert result["committed_tags"] == 4
    assert result["inbox_rows"] == 4


@pytest.mark.skipif(not _rabbitmq_live(), reason="booktrade-bt3-rabbitmq-1 is not running/healthy")
def test_broker_outage_lost_confirm_and_auto_recovery():
    """Stop real RabbitMQ container during Outbox publish, verify backoff without PUBLISHED, then restart and recover."""
    tag = uuid4().hex[:8]
    rk = f"test.m2t1.outage.{tag}.v1"
    q_name = f"bt3.test.m2t1.outage.{tag}"
    event_id = str(uuid4())

    # Step 1: Declare durable queue before outage so message is routable once RabbitMQ returns.
    declare_only = f"""
import asyncio, json, os
import aio_pika
from bt_common.messaging import EVENTS_EXCHANGE, declare_service_queue

async def main():
    conn = await aio_pika.connect(os.environ["RABBITMQ_URL"], timeout=5.0)
    try:
        ch = await conn.channel()
        await declare_service_queue(ch, queue_name="{q_name}", exchange_name=EVENTS_EXCHANGE, routing_keys=["{rk}"])
    finally:
        await conn.close()
    print(json.dumps({{"ok": True}}))

asyncio.run(main())
"""
    assert _exec_in_catalog_worker(declare_only)["ok"] is True

    try:
        # Stop real RabbitMQ broker!
        _run([*WSL, "docker", "stop", "booktrade-bt3-rabbitmq-1"])

        # Enqueue Outbox row + attempt relay while broker is DOWN + also verify lost-confirm publisher fails safely.
        during_outage = f"""
import asyncio, json, os
from uuid import UUID, uuid4
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from bt_common.messaging import (
    PublishConfirmError,
    RabbitMQOutboxRelay,
    RabbitMQPublisher,
    enqueue_rabbitmq_event,
)
from services.catalog.models import CatalogOutboxEvent

class LostConfirmPublisher(RabbitMQPublisher):
    async def publish_envelope(self, envelope, *, routing_key, exchange_name=None, headers=None, timeout=None):
        raise PublishConfirmError("simulated_lost_confirm")

async def main():
    engine = create_async_engine(os.environ["DATABASE_URL"], pool_size=2, max_overflow=0)
    sessions = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    try:
        async with sessions.begin() as session:
            enqueue_rabbitmq_event(
                session,
                CatalogOutboxEvent,
                message_id=UUID("{event_id}"),
                routing_key="{rk}",
                event_type="{rk}",
                producer="catalog",
                aggregate_id=uuid4(),
                payload={{"tag": "{tag}", "phase": "outage_test"}},
            )
        # 1) Real broker-down attempt via real RabbitMQPublisher
        pub = RabbitMQPublisher(os.environ["RABBITMQ_URL"], publish_timeout=1.5)
        relay = RabbitMQOutboxRelay(
            sessions, CatalogOutboxEvent, pub, service_name="catalog-outage", backoff_base_seconds=0.1
        )
        await relay.process_one()
        await pub.close()

        # Wait briefly in case the live catalog-worker claimed event_id first while broker was down.
        import time as _t
        deadline = _t.monotonic() + 8.0
        row = None
        while _t.monotonic() < deadline:
            async with sessions() as session:
                row = await session.get(CatalogOutboxEvent, UUID("{event_id}"))
                if row is not None and row.last_error == "publish_confirm_failed":
                    break
            await asyncio.sleep(0.2)
        assert row is not None and row.status == "PENDING", f"Broker down must stay PENDING, got {{row.status if row else None}}"
        assert row.published_at is None
        assert row.last_error == "publish_confirm_failed", f"Expected publish_confirm_failed, got {{row.last_error}}"
        assert row.attempts >= 1

        # 2) Simulated lost confirm on a separate row
        lost_id = uuid4()
        async with sessions.begin() as session:
            enqueue_rabbitmq_event(
                session,
                CatalogOutboxEvent,
                message_id=lost_id,
                routing_key="{rk}",
                event_type="{rk}",
                producer="catalog",
                aggregate_id=uuid4(),
                payload={{"tag": "{tag}", "phase": "lost_confirm"}},
            )
        lost_relay = RabbitMQOutboxRelay(
            sessions,
            CatalogOutboxEvent,
            LostConfirmPublisher(os.environ["RABBITMQ_URL"]),
            service_name="catalog-lost",
            backoff_base_seconds=0.1,
        )
        # Drain due rows until lost_id is attempted by LostConfirmPublisher or live worker
        for _ in range(10):
            await lost_relay.process_one()
            async with sessions() as session:
                lost_row = await session.get(CatalogOutboxEvent, lost_id)
                if lost_row is not None and lost_row.last_error == "publish_confirm_failed":
                    break
            await asyncio.sleep(0.15)
        assert lost_row is not None and lost_row.status == "PENDING"
        assert lost_row.published_at is None
        assert lost_row.last_error == "publish_confirm_failed"
        print(json.dumps({{"ok": True, "lost_id": str(lost_id)}}))
    finally:
        await engine.dispose()

asyncio.run(main())
"""
        outage_res = _exec_in_catalog_worker(during_outage)
        assert outage_res["ok"] is True
        lost_id = outage_res["lost_id"]
    finally:
        _run([*WSL, "docker", "start", "booktrade-bt3-rabbitmq-1"], check=False)
        deadline = time.monotonic() + 45
        amqp_ready = False
        while time.monotonic() < deadline:
            if _rabbitmq_live():
                probe = _run(
                    [
                        *WSL,
                        "docker",
                        "exec",
                        "-i",
                        "booktrade-bt3-catalog-worker-1",
                        "python",
                        "-",
                    ],
                    input_text=(
                        "import asyncio, os, aio_pika\n"
                        "async def f():\n"
                        "    c = await aio_pika.connect(os.environ['RABBITMQ_URL'], timeout=2.0)\n"
                        "    await c.close()\n"
                        "asyncio.run(f())\n"
                    ),
                    check=False,
                )
                if probe.returncode == 0:
                    amqp_ready = True
                    break
            time.sleep(1.0)
        assert amqp_ready, "booktrade-bt3-rabbitmq-1 AMQP listener failed to recover ready"

    # Wait for live catalog-worker (or relay) to publish both rows once RabbitMQ is healthy again!
    verify_recovered = f"""
import asyncio, json, os, time
from uuid import UUID
import aio_pika
from sqlalchemy import delete, func, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from services.catalog.models import CatalogOutboxEvent

async def main():
    engine = create_async_engine(os.environ["DATABASE_URL"], pool_size=1, max_overflow=0)
    sessions = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    ids = [UUID("{event_id}"), UUID("{lost_id}")]
    try:
        # Make both rows immediately due so the live catalog-worker picks them up right away.
        async with sessions.begin() as session:
            await session.execute(
                update(CatalogOutboxEvent)
                .where(CatalogOutboxEvent.event_id.in_(ids), CatalogOutboxEvent.status == "PENDING")
                .values(available_at=func.clock_timestamp())
            )
        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline:
            async with sessions() as session:
                r1 = await session.get(CatalogOutboxEvent, ids[0])
                r2 = await session.get(CatalogOutboxEvent, ids[1])
                if r1.status == "PUBLISHED" and r2.status == "PUBLISHED":
                    break
            await asyncio.sleep(0.3)
        async with sessions() as session:
            r1 = await session.get(CatalogOutboxEvent, ids[0])
            r2 = await session.get(CatalogOutboxEvent, ids[1])
            assert r1.status == "PUBLISHED" and r1.published_at is not None, f"r1={{r1.status}}"
            assert r2.status == "PUBLISHED" and r2.published_at is not None, f"r2={{r2.status}}"

        # Verify both messages durably arrived in RabbitMQ queue!
        conn = await aio_pika.connect(os.environ["RABBITMQ_URL"], timeout=5.0)
        try:
            ch = await conn.channel()
            q = await ch.declare_queue("{q_name}", passive=True)
            seen = set()
            for _ in range(5):
                m = await q.get(no_ack=False, fail=False)
                if m is None:
                    break
                seen.add(m.message_id)
                await m.ack()
            assert str(ids[0]) in seen and str(ids[1]) in seen, f"Missing delivered messages: {{seen}}"
            await ch.queue_delete("{q_name}")
            await ch.queue_delete("{q_name}.dlq")
        finally:
            await conn.close()
        print(json.dumps({{"ok": True, "recovered": len(seen)}}))
    finally:
        async with sessions.begin() as session:
            await session.execute(delete(CatalogOutboxEvent).where(CatalogOutboxEvent.event_id.in_(ids)))
        await engine.dispose()

asyncio.run(main())
"""
    rec_res = _exec_in_catalog_worker(verify_recovered)
    assert rec_res["ok"] is True
    assert rec_res["recovered"] == 2


@pytest.mark.skipif(not _rabbitmq_live(), reason="booktrade-bt3-rabbitmq-1 is not running/healthy")
def test_live_auth_and_catalog_workers_relay_domain_events_to_rabbitmq():
    """Verify real signup/book create/update emit RABBITMQ Outbox rows relayed via bt3.events."""
    tag = uuid4().hex[:6]
    email = f"mq-{tag}@example.org"
    username = f"mq{tag}"
    password = "SyntheticMqPass123!"
    tap_queue = f"bt3.test.m2t1.tap.{tag}"
    user_uid = None
    book_uid = None

    # Create a temporary tap queue bound to bt3.events so verification works both before and after trade-worker starts.
    setup_tap = f"""
import asyncio, json, os
import aio_pika
from bt_common.messaging import EVENTS_EXCHANGE, declare_bt3_topology, declare_service_queue

async def main():
    conn = await aio_pika.connect(os.environ["RABBITMQ_URL"], timeout=5.0)
    try:
        ch = await conn.channel()
        await declare_bt3_topology(ch)
        await declare_service_queue(
            ch,
            queue_name="{tap_queue}",
            exchange_name=EVENTS_EXCHANGE,
            routing_keys=["user.upserted.v1", "book.upserted.v1"],
        )
    finally:
        await conn.close()
    print(json.dumps({{"ok": True}}))

asyncio.run(main())
"""
    assert _exec_in_catalog_worker(setup_tap)["ok"] is True

    with httpx.Client(base_url=GATEWAY_URL, timeout=5.0) as client:
        try:
            su = client.post(
                "/api/v1/auth/signup",
                json={"email": email, "username": username, "first_name": "MQ", "last_name": "User", "password": password},
            )
            assert su.status_code == 201, su.text
            user_uid = su.json()["user"]["uid"]
            _pg_exec(
                "bt3_auth",
                "auth_db",
                "BT3_AUTH_DB_PASSWORD",
                f"UPDATE users SET is_verified = true WHERE uid = '{user_uid}';",
            )
            tok = client.post("/api/v1/auth/login", json={"email": email, "password": password}).json()["access_token"]
            headers = {"Authorization": f"Bearer {tok}"}

            cb = client.post(
                "/api/v1/books/",
                headers=headers,
                json={
                    "title": f"MQ Book {tag}",
                    "author": "MQ Author",
                    "publisher": "MQ Press",
                    "published_date": "2024-01-15",
                    "page_count": 200,
                    "language": "zh-CN",
                },
            )
            assert cb.status_code == 201, cb.text
            book_uid = cb.json()["uid"]

            ub = client.patch(f"/api/v1/books/{book_uid}", headers=headers, json={"title": f"MQ Book Updated {tag}"})
            assert ub.status_code == 200, ub.text

            # Wait up to 15s for auth-worker and catalog-worker to publish RABBITMQ events and complete LOCAL_CELERY.
            deadline = time.monotonic() + 15.0
            auth_pub = 0
            cat_pub = 0
            cat_local_done = 0
            while time.monotonic() < deadline:
                auth_pub = int(
                    _pg_exec(
                        "bt3_auth",
                        "auth_db",
                        "BT3_AUTH_DB_PASSWORD",
                        f"SELECT count(*) FROM outbox_events WHERE channel='RABBITMQ' AND event_type='user.upserted.v1' "
                        f"AND status='PUBLISHED' AND published_at IS NOT NULL AND payload->>'aggregate_id'='{user_uid}';",
                    ).stdout.strip()
                    or "0"
                )
                cat_pub = int(
                    _pg_exec(
                        "bt3_catalog",
                        "catalog_db",
                        "BT3_CATALOG_DB_PASSWORD",
                        f"SELECT count(*) FROM outbox_events WHERE channel='RABBITMQ' AND event_type='book.upserted.v1' "
                        f"AND status='PUBLISHED' AND published_at IS NOT NULL AND payload->>'aggregate_id'='{book_uid}';",
                    ).stdout.strip()
                    or "0"
                )
                cat_local_done = int(
                    _pg_exec(
                        "bt3_catalog",
                        "catalog_db",
                        "BT3_CATALOG_DB_PASSWORD",
                        f"SELECT count(*) FROM outbox_events WHERE channel='LOCAL_CELERY' AND status='COMPLETED' "
                        f"AND payload::text LIKE '%{book_uid}%';",
                    ).stdout.strip()
                    or "0"
                )
                if auth_pub >= 1 and cat_pub >= 2 and cat_local_done >= 2:
                    break
                time.sleep(0.5)

            assert auth_pub >= 1, f"Expected auth user.upserted.v1 PUBLISHED, got {auth_pub}"
            assert cat_pub >= 2, f"Expected catalog book.upserted.v1 (create+update) PUBLISHED, got {cat_pub}"
            assert cat_local_done >= 2, f"Expected LOCAL_CELERY invalidations COMPLETED, got {cat_local_done}"

            # Confirm messages actually arrived via bt3.events into the tap queue!
            inspect_queue = f"""
import asyncio, json, os
import aio_pika

async def main():
    conn = await aio_pika.connect(os.environ["RABBITMQ_URL"], timeout=5.0)
    try:
        ch = await conn.channel()
        q = await ch.declare_queue("{tap_queue}", passive=True)
        found_user = False
        found_book_versions = []
        for _ in range(100):
            m = await q.get(no_ack=False, fail=False)
            if m is None:
                break
            body = json.loads(m.body.decode("utf-8"))
            agg = body.get("aggregate_id")
            if agg == "{user_uid}":
                found_user = True
            elif agg == "{book_uid}":
                found_book_versions.append(body.get("aggregate_version"))
            await m.ack()
        print(json.dumps({{"found_user": found_user, "book_versions": sorted(found_book_versions)}}))
    finally:
        await conn.close()

asyncio.run(main())
"""
            qres = _exec_in_catalog_worker(inspect_queue)
            assert qres["found_user"] is True, qres
            assert qres["book_versions"] == [1, 2], qres
        finally:
            teardown_tap = f"""
import asyncio, json, os
import aio_pika

async def main():
    conn = await aio_pika.connect(os.environ["RABBITMQ_URL"], timeout=5.0)
    try:
        ch = await conn.channel()
        for qn in ("{tap_queue}", "{tap_queue}.dlq"):
            try:
                await ch.queue_delete(qn)
            except Exception:
                pass
    finally:
        await conn.close()
    print(json.dumps({{"ok": True}}))

asyncio.run(main())
"""
            _exec_in_catalog_worker(teardown_tap)
            if book_uid:
                _pg_exec(
                    "bt3_catalog",
                    "catalog_db",
                    "BT3_CATALOG_DB_PASSWORD",
                    f"DELETE FROM books WHERE uid='{book_uid}'; DELETE FROM outbox_events WHERE payload::text LIKE '%{book_uid}%';",
                    check=False,
                )
            if user_uid:
                _pg_exec(
                    "bt3_auth",
                    "auth_db",
                    "BT3_AUTH_DB_PASSWORD",
                    f"DELETE FROM users WHERE uid='{user_uid}'; DELETE FROM outbox_events WHERE payload::text LIKE '%{user_uid}%';",
                    check=False,
                )
