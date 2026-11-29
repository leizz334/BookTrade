"""Exercise real HTTP, shared transactions, Streams and checkout limits in isolated Compose."""

import asyncio
import os
from collections import Counter
from datetime import UTC, date, datetime, timedelta
from statistics import median
from time import perf_counter
from uuid import UUID, uuid4

import httpx
from sqlalchemy import text

from src.auth.utils import issue_session_tokens
from src.config import Config
from src.db.main import async_engine
from src.db.models import Book, Listing, User
from src.flash_sales.runtime import GROUP, SaleKeys, isolated_mode, redis_client

API = '/api/v1'


def headers(user, key=None):
    result = {'Authorization': 'Bearer ' + issue_session_tokens(user)['access_token']}
    if key:
        result['Idempotency-Key'] = key
    return result


async def db_check():
    if not isolated_mode() or Config.REDIS_URL != 'redis://redis-critical:6379/15':
        raise RuntimeError('Run only inside isolated flash-test Compose')
    async with async_engine.connect() as conn:
        assert tuple((await conn.exec_driver_sql('SELECT current_database(), current_user')).one()) == (
            'booktrade_test', 'booktrade_test',
        )


async def monitor(stop, samples):
    async with async_engine.connect() as conn:
        while not stop.is_set():
            samples.append(await conn.scalar(text("SELECT numbackends FROM pg_stat_database WHERE datname=current_database()")))
            await conn.rollback()  # PostgreSQL caches statistics snapshots inside transactions.
            try:
                await asyncio.wait_for(stop.wait(), .03)
            except TimeoutError:
                continue


async def transaction_smoke(client):
    seed = uuid4().hex[:8]
    users = [User(uid=uuid4(), username=f'm3{seed}{i}', email=f'm3{seed}{i}@example.org', first_name='Test',
                  last_name='Only', role='user', is_verified=True, password_hash=f'no-password-{seed}') for i in range(7)]
    book, listing = uuid4(), uuid4()
    activity = None
    stop, samples = asyncio.Event(), []
    sampling = asyncio.create_task(monitor(stop, samples))
    try:
        async with async_engine.begin() as conn:
            await conn.execute(User.__table__.insert(), [dict(u.model_dump(), password_hash=u.password_hash) for u in users])
            await conn.execute(Book.__table__.insert().values(uid=book, title='M3 synthetic', author='Fixture',
                               publisher='Fixture', published_date=date(2020, 1, 1), language='en', page_count=12,
                               user_uid=users[0].uid))
            await conn.execute(Listing.__table__.insert().values(uid=listing, book_uid=book, seller_uid=users[0].uid,
                               price_cents=590, stock=8))
        for _ in range(4):
            assert (await client.get(f"{API}/books/{book}")).status_code == 200
        seller = headers(users[0])
        # An idle Redis connection can fail closed once after broker restart.
        # Warm the read-only auth path before sending any purchase or lifecycle write.
        for _ in range(6):
            me = await client.get(f"{API}/auth/me", headers=seller)
            if me.status_code == 503:
                assert me.json().get("error_code") == "authentication_unavailable"
                await asyncio.sleep(.15)
            else:
                me.raise_for_status()
        assert (await client.get(f"{API}/auth/me", headers=seller)).status_code == 200
        now = datetime.now(UTC)
        created = await client.post(f'{API}/flash-sales/', headers=seller, json={
            'listing_uid': str(listing), 'quota': 3, 'price_cents': 500,
            'starts_at': (now-timedelta(minutes=2)).isoformat(), 'ends_at': (now+timedelta(hours=1)).isoformat(),
        })
        assert created.status_code == 201, created.text
        activity = UUID(created.json()['uid'])
        flash = f'{API}/flash-sales/{activity}'
        active = await client.post(f'{flash}/activate', headers=seller)
        assert active.status_code == 200, active.text
        orders, flash_attempts = await asyncio.gather(
            asyncio.gather(*(client.post(f'{API}/orders/', headers=headers(users[1], 'ordinary-idempotency'), json={
                'listing_uid': str(listing), 'quantity': 2,
            }) for _ in range(12))),
            asyncio.gather(*(client.post(f'{flash}/purchase', headers={**headers(user, 'flash-op'),
                           'X-Flash-Generation': '1'}, json={}) for user in users[1:])),
        )
        assert Counter(r.status_code for r in orders) == {201: 1, 200: 11}, [r.status_code for r in orders]
        assert len({r.json()['uid'] for r in orders}) == 1
        assert Counter(r.status_code for r in flash_attempts) == {202: 3, 409: 3}, [r.text for r in flash_attempts]
        accepted = [(user, r.json()['request_id']) for user, r in zip(users[1:], flash_attempts) if r.status_code == 202]
        strand = os.getenv("SMOKE_STRAND_STREAM") == "1"
        keys = SaleKeys(activity, 1)
        if strand:
            async with redis_client() as redis:
                stranded = await redis.xreadgroup(GROUP, "m4-stopped-fixture", {keys.stream: ">"}, count=1)
                assert sum(len(batch) for _, batch in stranded) == 1
        async with asyncio.timeout(55 if strand else 20):
            while True:
                results = [(await client.get(f'{API}/flash-sales/requests/{uid}', headers=headers(user))).json()
                           for user, uid in accepted]
                if all(r.get('status') == 'SUCCEEDED' for r in results):
                    break
                await asyncio.sleep(.2)
        assert len({r['order_uid'] for r in results}) == 3
        async with redis_client() as redis:
            if strand:
                _, fields = (await redis.xrange(keys.stream, count=1))[0]
                await redis.xadd(keys.stream, fields)
            async with asyncio.timeout(15):
                while True:
                    group = next(g for g in await redis.xinfo_groups(keys.stream) if g['name'] == GROUP)
                    if group['pending'] == 0 and group['lag'] == 0:
                        break
                    await asyncio.sleep(.1)
        if strand:
            print('Stranded PEL request recovered and duplicate Stream delivery drained')
        async with async_engine.connect() as conn:
            stock = (await conn.execute(text('SELECT stock,reserved_stock,flash_stock FROM listings WHERE uid=:uid'),
                                        {'uid': listing})).one()
            assert tuple(stock) == (3, 2, 3)
        diffs = await client.get(f'{flash}/reconciliation', headers=seller)
        assert diffs.status_code == 200 and set(diffs.json().values()) == {0}
        assert (await client.post(f'{flash}/close', headers=seller)).status_code == 200
        print('12 retries: 1 ordinary order; 6 flash requests for 3 units: 3 PG orders, 3 sold out; reconciliation zero')
    finally:
        stop.set()
        await sampling
        if samples:
            print('Sampled peak PG connections including diagnostic client:', max(samples))
        async with async_engine.begin() as conn:
            if activity is not None:
                await conn.execute(text('DELETE FROM flash_requests WHERE activity_uid=:uid'), {'uid': activity})
            await conn.execute(text('DELETE FROM orders WHERE uid IN (SELECT order_uid FROM order_items WHERE listing_uid=:uid)'),
                               {'uid': listing})
            if activity is not None:
                await conn.execute(text('DELETE FROM flash_activities WHERE uid=:uid'), {'uid': activity})
            await conn.execute(text('DELETE FROM listings WHERE uid=:uid'), {'uid': listing})
            await conn.execute(text('DELETE FROM books WHERE uid=:uid'), {'uid': book})
            for user in users:
                await conn.execute(text('DELETE FROM users WHERE uid=:uid'), {'uid': user.uid})
        if activity is not None:
            async with redis_client() as redis:
                keys = SaleKeys(activity, 1)
                await redis.delete(keys.ledger, keys.stream)
    assert max(samples) <= 26, samples


async def cache_smoke(client):
    stop, samples = asyncio.Event(), []
    sampler = asyncio.create_task(monitor(stop, samples))
    try:
        async with async_engine.begin() as blocker:
            await blocker.exec_driver_sql('LOCK TABLE books IN ACCESS EXCLUSIVE MODE')
            replies = await asyncio.gather(*(client.get(f'{API}/books/{uuid4()}') for _ in range(24)))
            assert all(r.status_code == 503 and r.json().get('error_code') == 'book_detail_unavailable' for r in replies)
        assert (await client.get(f'{API}/books/{uuid4()}')).status_code == 404
        async with asyncio.timeout(8):
            while (await client.get('/health/ready')).status_code != 200:
                await asyncio.sleep(.25)
    finally:
        stop.set()
        await sampler
    print('24 blocked cold misses fail fast/timeout; recovery is 404 with PG available; peak PG:', max(samples))
    assert max(samples) <= 27  # includes diagnostics and the deliberate blocker


async def ingress_smoke(client):
    # A small local limit check, separate from business correctness and M5 load.
    request = await client.post(f'{API}/books/', content=b'0' * (128 * 1024 + 1))
    assert request.status_code == 413
    result = Counter(r.status_code for r in await asyncio.gather(*(client.get('/health/live') for _ in range(72))))
    assert set(result) == {200, 429}, result
    print('Ingress body cap 413; local rate-limit sample:', dict(result))


async def health_sample(client):
    times = []
    for _ in range(24):
        start = perf_counter()
        assert (await client.get('/health/live')).status_code == 200
        times.append((perf_counter() - start) * 1000)
    print('24 sequential warm HTTP probes, median ms:', round(median(times), 3))


async def main():
    await db_check()
    handlers = {'transaction': transaction_smoke, 'cache-offline': cache_smoke,
                'ingress': ingress_smoke, 'health': health_sample}
    async with httpx.AsyncClient(base_url='http://proxy:8080', headers={'Host': 'localhost'},
                                 trust_env=False, timeout=7) as client:
        await handlers[os.getenv('SMOKE_MODE', 'transaction')](client)
    await async_engine.dispose()


asyncio.run(main())
