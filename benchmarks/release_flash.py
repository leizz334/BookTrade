"""Send matched PG/Stream workloads; measure actual commits independently of HTTP."""
import argparse
import asyncio
import csv
import json
from collections import Counter
from datetime import timedelta
from math import ceil
from pathlib import Path
from time import perf_counter
from uuid import UUID, uuid4

from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker
from sqlmodel.ext.asyncio.session import AsyncSession

from benchmarks.load import ROOT, seed, seed_data, stats
from benchmarks.load_contracts import isolated_endpoints
from benchmarks.release_read import server
from src.auth.utils import issue_session_tokens
from src.config import Config
from src.db.main import async_engine
from src.db.models import User
from src.flash_sales.consumer import StreamConsumer
from src.flash_sales.runtime import GROUP, SaleKeys
from src.flash_sales.service import operation_uid

USERS, QUOTA, CONCURRENCY, REPEATS = 1000, 100, 24, 3
HASH = 'synthetic-disabled-login'


def distribution(values):
    data = sorted(values)
    return {str(q): round(data[ceil(len(data)*q)-1],3) for q in (.50,.95,.99)}


def save_csv(path, rows):
    with path.open('w', newline='', encoding='utf-8') as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def auth(person):
    return {'Authorization': 'Bearer ' + issue_session_tokens(User(**person,role='user',password_hash=HASH))['access_token']}


async def trial(client, name, pg, listing, buyers, seller, output):
    async with async_engine.connect() as conn:
        now = (await conn.exec_driver_sql('SELECT clock_timestamp()')).scalar_one()
    reply = await client.post('/api/v1/flash-sales/',headers=auth(seller),json={
        'listing_uid':str(listing),'quota':QUOTA,'price_cents':499,'admission_mode':'PG_TEST' if pg else 'REDIS',
        'starts_at':(now-timedelta(minutes=1)).isoformat(),'ends_at':(now+timedelta(hours=1)).isoformat(),
    })
    uid = UUID(reply.raise_for_status().json()['uid'])
    base = '/api/v1/flash-sales/'+str(uid)
    (await client.post(base+'/activate',headers=auth(seller))).raise_for_status()
    keys = SaleKeys(uid,1)
    sessions = async_sessionmaker(async_engine,class_=AsyncSession,expire_on_commit=False)
    samples, rows, visible = [], [], {}
    index = {operation_uid(uid,u['uid'],f'release-{i}'):i for i,u in enumerate(buyers)}
    jobs = iter(enumerate([auth(user) for user in buyers]))
    sql0 = (await client.get('/_benchmark/metrics')).json().get('',{})
    db0 = await stats()
    begin = perf_counter()
    drained = asyncio.Event()

    async def issue():
        for i,headers in jobs:
            sent = perf_counter()-begin
            r = await client.post(base+'/purchase'+('/pg' if pg else ''),json={},
                headers={**headers,'Idempotency-Key':f'release-{i}','X-Flash-Generation':'1'})
            ended = perf_counter()-begin
            rows.append({'op':i,'status':r.status_code,'sent_s':sent,'reply_s':ended,'http_ms':(ended-sent)*1000})
            assert r.status_code in ({200,409} if pg else {202,409}),r.text
            if r.status_code==409:
                assert r.json().get('failure_code')=='sold_out',r.text

    async with Redis.from_url(Config.REDIS_URL,decode_responses=True) as redis:
        async def consume():
            worker = StreamConsumer(redis,sessions,keys,f'release-{name}')
            while not drained.is_set():
                if not await worker.poll(count=24):
                    await asyncio.sleep(.025)

        async def sample():
            while not drained.is_set():
                async with async_engine.connect() as conn:
                    orders = (await conn.execute(text('SELECT uid FROM orders WHERE flash_activity_uid=:uid'),{'uid':uid})).scalars().all()
                    connections = (await conn.exec_driver_sql('SELECT numbackends FROM pg_stat_database WHERE datname=current_database()')).scalar_one()
                used = perf_counter()-begin
                for order in orders:
                    visible.setdefault(index[order],used)
                pending = unread = 0
                if not pg:
                    group = next(g for g in await redis.xinfo_groups(keys.stream) if g['name']==GROUP)
                    pending,unread = group['pending'],group['lag']
                samples.append({'seconds':used,'orders':len(orders),'pending':pending,'unread':unread,'pg_connections':connections})
                await asyncio.sleep(.05)

        work = asyncio.create_task(consume()) if not pg else None
        observer = asyncio.create_task(sample())
        try:
            await asyncio.wait_for(asyncio.gather(*(issue() for _ in range(CONCURRENCY))),160)
            ingress = perf_counter()-begin
            async with asyncio.timeout(25):
                while len(visible)<QUOTA or samples[-1]['pending'] or samples[-1]['unread']:
                    for job in (observer,work):
                        if job is not None and job.done():
                            await job
                    await asyncio.sleep(.05)
        finally:
            drained.set()
            await asyncio.gather(*(job for job in (observer,work) if job is not None))
    sql1 = (await client.get('/_benchmark/metrics')).json().get('',{})
    db1 = await stats()
    statuses = Counter(r['status'] for r in rows)
    assert statuses=={200 if pg else 202:QUOTA,409:USERS-QUOTA},statuses
    diffs = (await client.get(base+'/reconciliation',headers=auth(seller))).raise_for_status().json()
    assert set(diffs.values())=={0}
    for row in rows:
        seen = visible.get(row['op'])
        row['commit_seen_s'] = seen
        row['end_to_end_ms'] = max(0,(seen-row['sent_s'])*1000) if seen is not None else None
    save_csv(output/f'{name}-requests.csv',rows)
    save_csv(output/f'{name}-queue.csv',samples)
    (await client.post(base+'/close',headers=auth(seller))).raise_for_status()
    return {'lane':'pg' if pg else 'stream','statuses':dict(statuses),'commit_count':len(visible),
            'ingress_seconds':ingress,'ingress_qps':USERS/ingress,'orders_tps':QUOTA/max(visible.values()),
            'http_ms':distribution([r['http_ms'] for r in rows]),
            'end_to_end_ms':distribution([r['end_to_end_ms'] for r in rows if r['end_to_end_ms'] is not None]),
            'peak_backlog':max(r['pending']+r['unread'] for r in samples),
            'drain_after_ingress_s':max(0,samples[-1]['seconds']-ingress) if not pg else None,
            'pg_peak_sample':max(r['pg_connections'] for r in samples),
            'api_sql_delta':{k:v-sql0.get(k,0) for k,v in sql1.items() if k!='peak_checked_out'},
            'pg_stats_delta':{k:v-db0[k] for k,v in db1.items()},'reconciliation':diffs}


async def main(output):
    isolated_endpoints(Config.DATABASE_URL,Config.REDIS_URL,Config.REDIS_KEY_PREFIX)
    output.mkdir(parents=True)
    run = uuid4().hex
    people, books, listings = seed_data(run)
    seller = people[0]
    buyers = [{'uid':uuid4(),'username':f'b{run[:7]}{i}','email':f'b-{run}-{i}@example.org'} for i in range(USERS)]
    sale_listings = [uuid4() for _ in range(2*REPEATS)]
    prefix = f'{Config.REDIS_KEY_PREFIX}performance:{run}:'
    report = {'requests_per_trial':USERS,'concurrency':CONCURRENCY,'quota':QUOTA,'repeats':REPEATS,'trials':{}}
    try:
        await seed(people,books,listings,run,HASH)
        async with async_engine.begin() as conn:
            await conn.execute(text('''INSERT INTO users (uid,username,email,first_name,last_name,password_hash,is_verified,role)
                VALUES (:uid,:username,:email,'Perf','Fixture',:hash,true,'user')'''),[{**u,'hash':HASH} for u in buyers])
            # One listing per activity; use different books to meet the active listing uniqueness rule.
            await conn.execute(text('''INSERT INTO listings (uid, book_uid, seller_uid, price_cents,stock)
                VALUES (:uid,:book,:seller,499,:stock)'''),[
                    {'uid':listing,'book':books[8+i],'seller':seller['uid'],'stock':QUOTA} for i,listing in enumerate(sale_listings)])
        Config.REDIS_KEY_PREFIX = prefix
        async with server(ROOT,prefix,output,'flash',flash=True) as (client,_):
            for repeat in range(REPEATS):
                for index,pg in enumerate((False,True) if repeat%2==0 else (True,False)):
                    name = ('pg' if pg else 'stream')+f'-{repeat+1}'
                    report['trials'][name] = await trial(client,name,pg,sale_listings[repeat*2+index],buyers,seller,output)
                    (output/'audit.json').write_text(json.dumps(report,indent=2)+'\n')
                    print(name,report['trials'][name],flush=True)
    finally:
        async with async_engine.begin() as conn:
            args={'seller':seller['uid']}
            await conn.execute(text('''DELETE FROM flash_requests WHERE activity_uid IN
                (SELECT uid FROM flash_activities WHERE listing_uid IN (SELECT uid FROM listings WHERE seller_uid=:seller))'''),args)
            await conn.execute(text('''DELETE FROM orders WHERE uid IN
                (SELECT order_uid FROM order_items WHERE listing_uid IN (SELECT uid FROM listings WHERE seller_uid=:seller))'''),args)
            await conn.execute(text('DELETE FROM flash_activities WHERE listing_uid IN (SELECT uid FROM listings WHERE seller_uid=:seller)'),args)
            for table,column in [('listings','seller_uid'),('books','user_uid')]:
                await conn.execute(text(f'DELETE FROM {table} WHERE {column}=:seller'),args)
            await conn.execute(text('DELETE FROM users WHERE uid=ANY(:ids)'),{'ids':[u['uid'] for u in people+buyers]})
        async with Redis.from_url(Config.REDIS_URL) as redis:
            keys = [key async for key in redis.scan_iter(match=f'{prefix}*')]
            if keys:
                await redis.delete(*keys)
        await async_engine.dispose()


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output',type=Path,required=True)
    asyncio.run(main(parser.parse_args().output.resolve()))
