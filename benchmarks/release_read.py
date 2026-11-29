"""Three matched Locust repetitions on local fixtures without worktree or schema changes."""
import argparse
import asyncio
import json
import os
import socket
import subprocess
import sys
import tarfile
from contextlib import asynccontextmanager
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import httpx
from redis.asyncio import Redis

from benchmarks.load import ROOT, BOOK_COUNT, hidden_window, remove_seed, run_trial, seed, seed_data, stats, stop, wait_ready
from benchmarks.load_contracts import isolated_endpoints
from src.config import Config
from src.db.main import async_engine

BASE = '5a52be6'


@asynccontextmanager
async def server(root, prefix, output, label, *, fault=None, flash=False):
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        port = str(sock.getsockname()[1])
    address = f'http://127.0.0.1:{port}'
    guard = uuid4().hex
    env = {**os.environ, 'REDIS_KEY_PREFIX': prefix, 'BOOKTRADE_BENCH_GUARD': guard,
           'FLASH_SALE_TEST_MODE': str(flash).lower()}
    if fault:
        env['CACHE_REDIS_URL'] = fault
    with TemporaryDirectory() as work, (Path(work) / 'api.log').open('wb') as log:
        process = await asyncio.create_subprocess_exec(sys.executable, '-m', 'uvicorn', 'benchmarks.load_server:app',
            '--host', '127.0.0.1', '--port', port, '--no-proxy-headers', '--no-access-log',
            cwd=root, env=env, stdout=log, stderr=log, **hidden_window())
        try:
            async with httpx.AsyncClient(base_url=address, headers={'X-Benchmark-Run': guard}, trust_env=False) as client:
                await wait_ready(client, process)
                yield client, {'host': address, 'guard': guard}
        except Exception:
            await stop(process)
            (output / f'{label}-api.log').write_bytes((Path(work) / 'api.log').read_bytes())
            raise
        finally:
            await stop(process)


async def main(output):
    isolated_endpoints(Config.DATABASE_URL, Config.REDIS_URL, Config.REDIS_KEY_PREFIX)
    async with async_engine.connect() as conn:
        assert tuple((await conn.exec_driver_sql('SELECT current_database(), current_user')).one()) == (
            'booktrade_test', 'booktrade_test',
        )
    output.mkdir(parents=True)
    run = uuid4().hex
    people, books, listings = seed_data(run)
    prefix = f'{Config.REDIS_KEY_PREFIX}performance:{run}:'
    report = {'baseline':BASE,'books':BOOK_COUNT,'repeats':3,'trials':{}}
    seeded = False
    try:
        await seed(people, books, listings, run, 'synthetic-disabled-login')
        seeded = True
        async with Redis.from_url(Config.REDIS_URL) as redis:
            async def plans(root, name, modes, fault=None):
                namespace = f'{prefix}{name}:'
                async with server(root, namespace, output, name, fault=fault) as (client, data):
                    for repetition in range(1, 4):
                        order = modes if repetition % 2 else tuple(reversed(modes))
                        for profile, workload, users, duration in order:
                            identifier = f'{name}-{profile}-{repetition}'
                            key = f'{namespace}cache:book-detail:v1:{books[0]}'
                            if workload == 'DetailRaceUser':
                                await redis.delete(key, key + ':fill')
                            elif profile == 'detail-hot':
                                (await client.get(f'/api/v1/books/{books[0]}')).raise_for_status()
                            before = (await client.get('/_benchmark/metrics')).json().get(profile, {})
                            db0 = await stats()
                            result = await run_trial(output, {**data,'books':[str(books[0])],'profile':profile}, identifier,
                                workload, users, duration, users if workload == 'DetailRaceUser' else None)
                            db1 = await stats()
                            after = (await client.get('/_benchmark/metrics')).json().get(profile, {})
                            result['sql_delta'] = {k:v-before.get(k,0) for k,v in after.items() if k != 'peak_checked_out'}
                            result['sql_checkout_peak_to_date'] = after.get('peak_checked_out',0)
                            result['pg_stats_delta'] = {k:db1[k]-v for k,v in db0.items()}
                            report['trials'][identifier] = result
                            (output / 'audit.json').write_text(json.dumps(report,indent=2)+'\n')
            modes = (('detail-hot','ReleaseReadUser',12,4),('detail-bypass','ReleaseReadUser',12,4))
            with TemporaryDirectory(prefix='booktrade-baseline-') as archive:
                packed = subprocess.check_output(['git','archive','--format=tar',BASE],cwd=ROOT)
                with tarfile.open(fileobj=BytesIO(packed)) as tar:
                    tar.extractall(archive, filter='data')
                await plans(archive, 'm0', modes)
            await plans(ROOT, 'm5', modes + (('detail-race','DetailRaceUser',24,8),('detail-no-lock','DetailRaceUser',24,8)))
            with socket.socket() as unavailable:
                unavailable.bind(('127.0.0.1', 0))
                await plans(ROOT,'fault',( ('detail-fault-bound','ReleaseReadUser',24,4),
                                         ('detail-fault-unbound','ReleaseReadUser',24,4)),
                            fault=f'redis://127.0.0.1:{unavailable.getsockname()[1]}/15')
    finally:
        if seeded:
            await remove_seed(people)
        async with Redis.from_url(Config.REDIS_URL) as redis:
            keys = [key async for key in redis.scan_iter(match=f'{prefix}*')]
            if keys:
                await redis.delete(*keys)
        await async_engine.dispose()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    asyncio.run(main(parser.parse_args().output.resolve()))
