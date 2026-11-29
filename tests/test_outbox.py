import asyncio
import socket
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import pytest
from celery.contrib.testing.worker import start_worker
from kombu.exceptions import OperationalError
from redis.asyncio import Redis
from sqlalchemy import delete, func, update
from sqlalchemy.ext.asyncio import async_sessionmaker
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from benchmarks.load_contracts import isolated_endpoints
from src.celery_tasks import c_app, consume_outbox
from src.config import Config
from src.db.main import async_engine
from src.db.models import OutboxEvent, Tag
from src.outbox import dispatcher
from src.outbox.dispatcher import dispatch_one
from src.outbox.service import DATABASE_HANDLERS, MAX_ATTEMPTS, Claim, claim_next, consume, enqueue, record_publish, replay_failed

TEST_EVENT = "test.outbox.rename"


@pytest.fixture
def run_outbox():
    try:
        isolated_endpoints(Config.DATABASE_URL, Config.REDIS_URL, Config.REDIS_KEY_PREFIX)
    except ValueError:
        pytest.skip("Outbox integration requires the isolated BookTrade services")
    name = f"outbox-{uuid4().hex}"
    tag_id = uuid4()
    ids = []
    sessions = async_sessionmaker(async_engine, class_=AsyncSession, expire_on_commit=False)

    def add(session):
        event_id = enqueue(session, TEST_EVENT, {"tag_id": str(tag_id), "run": name})
        ids.append(event_id)
        return event_id

    def run(scenario, *, seed=True):
        async def execute():
            try:
                async with async_engine.connect() as conn:
                    result = (await conn.exec_driver_sql("SELECT current_database(), current_user")).one()
                    assert tuple(result) == ("booktrade_test", "booktrade_test")
                    exists = await conn.exec_driver_sql("SELECT to_regclass('public.outbox_events') IS NOT NULL")
                    assert exists.scalar_one(), "Apply the Outbox migration in booktrade_test"
                    assert not (await conn.exec_driver_sql("SELECT EXISTS (SELECT 1 FROM outbox_events)")).scalar_one(), (
                        "Outbox tests require an idle test database with no preexisting events"
                    )
                if seed:
                    async with sessions.begin() as session:
                        session.add(Tag(uid=tag_id, name=name))
                try:
                    await scenario(sessions, tag_id, name, add)
                finally:
                    async with sessions.begin() as session:
                        if ids:
                            await session.exec(delete(OutboxEvent).where(OutboxEvent.event_id.in_(ids)))
                        await session.exec(delete(Tag).where(Tag.uid == tag_id))
            finally:
                await async_engine.dispose()
        asyncio.run(execute())

    return run


async def tag_suffix(session, payload):
    await session.exec(update(Tag).where(Tag.uid == UUID(payload["tag_id"])).values(name=Tag.name + "!"))


async def get(sessions, cls, uid):
    async with sessions() as session:
        return await session.get(cls, uid)


async def make_due(sessions, event_id, **values):
    async with sessions.begin() as session:
        await session.exec(update(OutboxEvent).where(OutboxEvent.event_id == event_id).values(
            available_at=func.clock_timestamp(), **values,
        ))


def test_business_transaction_and_outbox_commit_and_rollback_together(run_outbox):
    async def scenario(sessions, tag_id, name, add):
        with pytest.raises(RuntimeError, match="rollback"):
            async with sessions.begin() as session:
                session.add(Tag(uid=tag_id, name=name))
                rolled_back = add(session)
                await session.flush()
                raise RuntimeError("rollback")
        assert await get(sessions, Tag, tag_id) is None
        assert await get(sessions, OutboxEvent, rolled_back) is None
        async with sessions.begin() as session:
            session.add(Tag(uid=tag_id, name=name))
            committed = add(session)
            await session.flush()
            assert await get(sessions, OutboxEvent, committed) is None
        assert (await get(sessions, Tag, tag_id)).name == name
        assert (await get(sessions, OutboxEvent, committed)).status == "PENDING"
    run_outbox(scenario, seed=False)


def test_two_dispatchers_skip_locked_and_recover_before_and_after_publish(run_outbox):
    async def scenario(sessions, tag_id, name, add):
        async with sessions.begin() as session:
            a, b = add(session), add(session)
        async with sessions.begin() as blocker:
            await blocker.exec(select(OutboxEvent).where(OutboxEvent.event_id == a).with_for_update())
            first, other = await asyncio.gather(claim_next(sessions), claim_next(sessions))
            live = [claim for claim in (first, other) if claim]
            assert [claim.event_id for claim in live] == [b]
        before_publish = await claim_next(sessions)
        assert before_publish.event_id == a
        await make_due(sessions, a)
        replacement = await claim_next(sessions)
        assert replacement.event_id == a and replacement != before_publish
        await record_publish(sessions, replacement, published=True)
        assert (await get(sessions, OutboxEvent, a)).status == "DELIVERED"
        # Redis drops a published message or no worker receipt arrives before the deadline.
        await make_due(sessions, a)
        recovered = await claim_next(sessions)
        assert recovered.event_id == a and recovered != replacement
        handlers = {TEST_EVENT: tag_suffix}
        await consume(sessions, replacement, handlers)
        assert (await get(sessions, Tag, tag_id)).name == name
        await asyncio.gather(*(consume(sessions, recovered, handlers) for _ in range(8)))
        await record_publish(sessions, recovered, published=True)
        assert (await get(sessions, Tag, tag_id)).name == name + "!"
        event = await get(sessions, OutboxEvent, a)
        assert event.status == "COMPLETED" and event.attempts == 3 and event.completed_at is not None
    run_outbox(scenario)


def test_handler_failure_rolls_back_effect_then_operator_can_replay(run_outbox):
    async def fail(session, payload):
        await tag_suffix(session, payload)
        raise RuntimeError("synthetic handler failure")

    async def scenario(sessions, tag_id, name, add):
        async with sessions.begin() as session:
            event_id = add(session)
        assert not await replay_failed(sessions, event_id)
        await make_due(sessions, event_id, attempts=MAX_ATTEMPTS - 1)
        claim = await claim_next(sessions)
        await record_publish(sessions, claim, published=True)
        await consume(sessions, claim, {TEST_EVENT: fail})
        event = await get(sessions, OutboxEvent, event_id)
        assert event.status == "FAILED" and event.last_error == "handler_failed"
        assert (await get(sessions, Tag, tag_id)).name == name
        assert await replay_failed(sessions, event_id)
        next_claim = await claim_next(sessions)
        assert next_claim != claim
        await consume(sessions, next_claim, {TEST_EVENT: tag_suffix})
        event = await get(sessions, OutboxEvent, event_id)
        assert event.status == "COMPLETED" and event.attempts == 1
        assert (await get(sessions, Tag, tag_id)).name == name + "!"
    run_outbox(scenario)


def test_redis_broker_unavailable_then_worker_recovers_post_publish_crash(run_outbox, monkeypatch):
    monkeypatch.setitem(DATABASE_HANDLERS, TEST_EVENT, tag_suffix)
    queue = f"outbox-pytest-{uuid4().hex}"

    def publish(claim, connection=None):
        consume_outbox.apply_async(
            (str(claim.event_id), str(claim.token)), connection=connection, queue=queue,
            retry=False, ignore_result=True,
        )

    async def scenario(sessions, tag_id, name, add):
        async with sessions.begin() as session:
            event_id = add(session)
        try:
            with socket.socket() as closed:
                # Reserve a loopback port without listening; leave the shared Redis service running.
                closed.bind(("127.0.0.1", 0))
                port = closed.getsockname()[1]

                def offline(claim):
                    with c_app.connection_for_write(
                        f"redis://127.0.0.1:{port}/15",
                        transport_options={"socket_connect_timeout": 0.5},
                    ) as conn:
                        publish(claim, conn)

                assert await dispatch_one(sessions, offline)
            failed = await get(sessions, OutboxEvent, event_id)
            assert failed.status == "PENDING" and failed.last_error == "publish_failed"
            assert failed.claim_token is None and failed.attempts == 1
            async with sessions() as session:
                assert failed.available_at > (await session.exec(select(func.clock_timestamp()))).one()

            await make_due(sessions, event_id)
            stranded = await claim_next(sessions)
            await asyncio.to_thread(publish, stranded)
            # Redis accepted the task, but the Dispatcher died before recording DELIVERED.
            assert (await get(sessions, OutboxEvent, event_id)).status == "PENDING"
            await make_due(sessions, event_id)
            assert await dispatch_one(sessions, publish)
            delivered = await get(sessions, OutboxEvent, event_id)
            assert delivered.status == "DELIVERED" and delivered.attempts == 3
            with start_worker(
                c_app, queues=[queue], perform_ping_check=False,
            ):
                async with asyncio.timeout(15):
                    while (await get(sessions, OutboxEvent, event_id)).status != "COMPLETED":
                        await asyncio.sleep(0.05)
            assert (await get(sessions, Tag, tag_id)).name == name + "!"
        finally:
            async with Redis.from_url(Config.REDIS_URL) as client:
                # Only the two explicitly named keys for this unique priority-zero test queue.
                prefix = Config.REDIS_KEY_PREFIX
                await client.delete(f"{prefix}{queue}", f"{prefix}_kombu.binding.{queue}")

    run_outbox(scenario)


@pytest.mark.parametrize("published", [True, False])
def test_dispatcher_records_transport_outcome(published, monkeypatch):
    sessions = object()
    claim = Claim(uuid4(), uuid4())
    select_claim = AsyncMock(return_value=claim)
    record = AsyncMock()
    publish = Mock(side_effect=None if published else OperationalError("test broker down"))
    monkeypatch.setattr(dispatcher, "claim_next", select_claim)
    monkeypatch.setattr(dispatcher, "record_publish", record)

    assert asyncio.run(dispatch_one(sessions, publish))
    select_claim.assert_awaited_once_with(sessions)
    publish.assert_called_once_with(claim)
    record.assert_awaited_once_with(sessions, claim, published=published)
