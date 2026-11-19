import asyncio
import os
import socket
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pytest
from redis.asyncio import Redis
from sqlalchemy import text

from src.auth import routes
from src.config import Config
from src.db.main import async_engine

from test_authorization import sign_in
from test_order_creation import ORDERS, order_listing, persisted_order_inventory, place_order
from test_order_expiry import require_isolated_expiry_scan, wait_for_listing_waiter
from test_order_payment import make_expired


async def launch_celery(env, output, *args):
    flags = subprocess.CREATE_NO_WINDOW if sys.platform == "win32" else 0
    with output.open("wb") as log:
        return await asyncio.create_subprocess_exec(
            sys.executable, "-m", "celery", "-A", "src.celery_tasks:c_app", *args,
            env=env, stdout=log, stderr=log, creationflags=flags,
        )


async def wait_for_log(process, log, fragments):
    async with asyncio.timeout(25):
        while True:
            content = log.read_text(encoding="utf-8", errors="replace")
            if any(fragment in content for fragment in fragments):
                return
            assert process.returncode is None, "Celery exited before logging the expected event"
            await asyncio.sleep(0.1)


async def stop_process(process):
    if process is not None and process.returncode is None:
        try:
            process.kill()
        except ProcessLookupError:
            pass
        await asyncio.wait_for(process.wait(), 10)


async def forward_redis(reader, writer):
    upstream_reader, upstream = await asyncio.open_connection("127.0.0.1", 16379)

    async def forward(source, target):
        while data := await source.read(65536):
            target.write(data)
            await target.drain()

    relays = [
        asyncio.create_task(forward(reader, upstream)),
        asyncio.create_task(forward(upstream_reader, writer)),
    ]
    try:
        await asyncio.wait(relays, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for relay in relays:
            relay.cancel()
        await asyncio.gather(*relays, return_exceptions=True)
        upstream.close()
        writer.close()
        await asyncio.gather(upstream.wait_closed(), writer.wait_closed(), return_exceptions=True)


@pytest.fixture
def celery_logs():
    with TemporaryDirectory(prefix="booktrade-expiry-") as directory:
        yield Path(directory)


def test_beat_recovers_after_redis_outage_and_killed_worker(run_api, identity, monkeypatch, celery_logs):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        await require_isolated_expiry_scan()
        seller, seller_headers = await sign_in(client, identity())
        _, headers = await sign_in(client, identity("b"))
        namespace = f"{Config.REDIS_KEY_PREFIX}expiry:{uuid4().hex}:"
        env = {
            **os.environ,
            "DATABASE_URL": Config.DATABASE_URL,
            "REDIS_URL": Config.REDIS_URL,
            "REDIS_KEY_PREFIX": namespace,
            "ORDER_EXPIRY_INTERVAL_SECONDS": "1",
            "ORDER_EXPIRY_BATCH_SIZE": "5",
            "PYTHONIOENCODING": "utf-8",
        }

        with socket.socket() as target:
            target.bind(("127.0.0.1", 0))
            port = target.getsockname()[1]
        beat_env = {**env, "REDIS_URL": Config.REDIS_URL.replace("127.0.0.1:16379", f"127.0.0.1:{port}", 1)}
        assert beat_env["REDIS_URL"] != env["REDIS_URL"]
        worker_log = celery_logs / "worker.log"
        beat_log = celery_logs / "beat.log"
        restarted_log = celery_logs / "restarted.log"
        schedule = str(celery_logs / "beat-schedule")
        worker_options = (
            "worker", "--pool=solo", "--concurrency=1", "--loglevel=INFO",
            "--without-mingle", "--without-gossip", "--without-heartbeat",
            f"--hostname=expiry-{uuid4().hex[:10]}@%h",
        )
        worker = beat = restarted = proxy = None
        async with order_listing(client, seller, seller_headers) as (_, listing):
            placed = await place_order(client, headers, listing, "expiry-delivery", quantity=3)
            assert placed.status_code == 201
            uid = placed.json()["uid"]
            expires_at = await make_expired(uid)

            try:
                worker = await launch_celery(env, worker_log, *worker_options)
                await wait_for_log(worker, worker_log, [" ready."])
                beat = await launch_celery(beat_env, beat_log, "beat", "--loglevel=INFO", "--schedule", schedule)
                await wait_for_log(beat, beat_log, ["Connection refused", "10061", "Trying again"])
                assert await persisted_order_inventory(listing) == (7, 3, 1, 3)

                async with async_engine.begin() as acquired:
                    await acquired.execute(
                        text("SELECT uid FROM listings WHERE uid=:listing FOR UPDATE"), {"listing": listing},
                    )
                    blocker = (await acquired.execute(text("SELECT pg_backend_pid()"))).scalar_one()
                    proxy = await asyncio.start_server(forward_redis, "127.0.0.1", port)
                    await wait_for_listing_waiter(blocker)
                    # The worker has locked the order and is blocked before writing its reservation.
                    await stop_process(worker)

                assert await persisted_order_inventory(listing) == (7, 3, 1, 3)
                restarted = await launch_celery(env, restarted_log, *worker_options)
                await wait_for_log(restarted, restarted_log, ["Expired orders cancelled=1"])
                detail = await client.get(f"{ORDERS}/{uid}", headers=headers)
                assert detail.status_code == 200 and detail.json()["status"] == "CANCELLED"
                delay = (datetime.fromisoformat(detail.json()["update_at"]) - expires_at).total_seconds()
                assert 1 <= delay < 60
                print(f"Celery Redis recovery and worker crash recovery: cancellation delay {delay:.3f}s")
                assert await persisted_order_inventory(listing) == (10, 0, 0, 0)
            finally:
                await asyncio.gather(*(stop_process(process) for process in (beat, worker, restarted)))
                if proxy is not None:
                    proxy.close()
                    await proxy.wait_closed()
                async with Redis.from_url(Config.REDIS_URL) as redis:
                    keys = [key async for key in redis.scan_iter(match=f"{namespace}*")]
                    if keys:
                        await redis.delete(*keys)

    run_api(scenario)
