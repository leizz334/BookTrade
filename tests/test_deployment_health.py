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
