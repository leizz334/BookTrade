"""Guard one Compose worker; a Redis PING is not proof that tasks are consumed."""
import asyncio
import os
import signal
import sys
from dataclasses import dataclass
from uuid import uuid4

from kombu.exceptions import OperationalError
from prometheus_client import CollectorRegistry, Counter, Gauge, start_http_server
from redis.asyncio import Redis
from redis.exceptions import RedisError

from src.celery_tasks import c_app, consumption_probe
from src.config import Config
from src.daemon import shutdown_event, wait_or_stop
from src.observability.telemetry import emit

PROBE_PORT = 9102
PROBE_INTERVAL = 3
PROBE_DEADLINE = 5
MAX_AUTORESTARTS = 2


@dataclass
class Recovery:
    epoch: str | None = None
    changed: bool = False
    misses: int = 0
    restarts: int = 0

    def observe_epoch(self, epoch: str) -> None:
        if self.epoch is not None and self.epoch != epoch:
            self.changed = True
            self.misses = 0
        self.epoch = epoch

    def result(self, state: int, *, child_exited: bool = False) -> bool:
        if state == 1:
            self.changed = False
        self.misses = self.misses + 1 if state == 0 else 0
        return self.restarts < MAX_AUTORESTARTS and state != -1 and (
            child_exited or (self.changed and self.misses >= 2)
        )

    def restarted(self) -> None:
        self.restarts += 1
        self.misses = 0


def publish(nonce: str) -> None:
    options = {**c_app.conf.broker_transport_options, "socket_connect_timeout": 1, "socket_timeout": 1}
    with c_app.connection_for_write(transport_options=options) as connection:
        consumption_probe.apply_async((nonce,), expires=PROBE_DEADLINE, task_id=nonce,
                                       connection=connection, retry=False, ignore_result=True)


async def probe(redis: Redis, stop: asyncio.Event, recovery: Recovery) -> int:
    nonce = str(uuid4())
    try:
        async with asyncio.timeout(3):
            server = await redis.info('server')
            recovery.observe_epoch(server['run_id'])
            await asyncio.to_thread(publish, nonce)
    except (RedisError, OperationalError, OSError, TimeoutError):
        return -1
    try:
        async with asyncio.timeout(PROBE_DEADLINE):
            while not stop.is_set():
                if await redis.get(f'{Config.REDIS_KEY_PREFIX}worker:probe:{nonce}') == b'ack':
                    return 1
                await wait_or_stop(stop, .25)
    except TimeoutError:
        # Distinguish queue stall from a broker which disappeared during the wait.
        try:
            async with asyncio.timeout(1):
                await redis.ping()
        except (RedisError, OSError, TimeoutError):
            return -1
    except (RedisError, OSError):
        return -1
    return 0


async def start_worker():
    return await asyncio.create_subprocess_exec(
        sys.executable, '-m', 'celery', '-A', 'src.celery_tasks.c_app', 'worker', '--loglevel=INFO',
        '--concurrency=2', '--prefetch-multiplier=1', start_new_session=True,
        env={**os.environ, "PROMETHEUS_MULTIPROC_DIR": os.environ["WORKER_METRICS_DIR"]},
    )


async def stop_worker(child) -> None:
    if child.returncode is not None:
        return
    try:
        child.terminate()
    except ProcessLookupError:
        return
    try:
        await asyncio.wait_for(child.wait(), 15)
    except TimeoutError:
        # Only the process group this supervisor started; late-ACK deliveries can recover.
        try:
            os.killpg(child.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        await child.wait()


async def main():
    stop = shutdown_event()
    registry = CollectorRegistry()
    health = Gauge('booktrade_worker_consumption_state', '1 consumed fresh probe; 0 stale; -1 broker unavailable',
                   registry=registry)
    restarted = Counter('booktrade_worker_autorestarts_total', 'Bounded worker process restarts', registry=registry)
    health.set(-1)
    start_http_server(PROBE_PORT, registry=registry)
    recovery = Recovery()
    child = await start_worker()
    prior = None
    try:
        async with Redis.from_url(Config.REDIS_URL, socket_connect_timeout=1, socket_timeout=1) as redis:
            while not stop.is_set():
                state = await probe(redis, stop, recovery)
                health.set(state)
                if state != prior:
                    emit('worker.probe', state=state)
                    prior = state
                if not stop.is_set() and recovery.result(state, child_exited=child.returncode is not None):
                    emit('worker.autorestart', attempt=recovery.restarts + 1,
                         reason='broker_epoch_changed' if recovery.changed else 'process_exited')
                    await stop_worker(child)
                    if stop.is_set():
                        break
                    child = await start_worker()
                    recovery.restarted()
                    restarted.inc()
                await wait_or_stop(stop, PROBE_INTERVAL)
    finally:
        await stop_worker(child)


if __name__ == '__main__':
    asyncio.run(main())
