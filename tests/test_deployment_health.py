import socket

from src.config import Config
from src.flash_sales.runtime import isolated_mode

from test_book_cache_resilience import redis_url_at


def test_health_requires_critical_dependencies_not_cache(run_api, monkeypatch):
    async def scenario(client):
        with socket.socket() as closed:
            closed.bind(('127.0.0.1', 0))
            offline = redis_url_at(closed.getsockname()[1])
            monkeypatch.setattr(Config, 'CACHE_REDIS_URL', offline)
            assert (await client.get('/health/ready')).status_code == 200
            monkeypatch.setattr(Config, 'REDIS_URL', offline)
            assert (await client.get('/health/live')).status_code == 200
            assert (await client.get('/health/ready')).status_code == 503
    run_api(scenario)


def test_compose_flash_gate_requires_explicit_mode_and_fixed_test_identity(monkeypatch):
    monkeypatch.setattr(Config, 'DATABASE_URL', 'postgresql+asyncpg://booktrade_test:fake@db:5432/booktrade_test')
    monkeypatch.setattr(Config, 'REDIS_URL', 'redis://redis-critical:6379/15')
    monkeypatch.setattr(Config, 'REDIS_KEY_PREFIX', 'booktrade:test:test-gate:')
    monkeypatch.setattr(Config, 'FLASH_SALE_TEST_MODE', False)
    assert not isolated_mode()
    monkeypatch.setattr(Config, 'FLASH_SALE_TEST_MODE', True)
    assert isolated_mode()
    for name, wrong in [('DATABASE_URL', 'postgresql+asyncpg://booktrade:fake@db:5432/booktrade'),
                        ('REDIS_URL', 'redis://redis-cache:6379/15'), ('REDIS_KEY_PREFIX', 'booktrade:')]:
        with monkeypatch.context() as fault:
            fault.setattr(Config, name, wrong)
            assert not isolated_mode()


def test_postgres_enforces_detail_deadline_under_real_table_lock(run_api, monkeypatch):
    import asyncio
    from uuid import uuid4

    from src.db.main import async_engine

    async def scenario(client):
        monkeypatch.setattr(Config, 'BOOK_DETAIL_ORIGIN_TIMEOUT_SECONDS', .5)
        async with async_engine.begin() as blocker:
            await blocker.exec_driver_sql('LOCK TABLE books IN ACCESS EXCLUSIVE MODE')
            response = await asyncio.wait_for(client.get(f'/api/v1/books/{uuid4()}'), 2)
            assert response.status_code == 503 and response.json()['error_code'] == 'book_detail_unavailable'
        assert (await client.get(f'/api/v1/books/{uuid4()}')).status_code == 404
    run_api(scenario)
