import pytest

from src.config import Config
from src.flash_sales.runtime import isolated_mode


@pytest.mark.parametrize('change,allowed', [
    ({}, True),
    ({'FLASH_SALE_DEMO_MODE': False}, False),
    ({'FLASH_SALE_TEST_MODE': True}, False),
    ({'DATABASE_URL': 'postgresql+asyncpg://booktrade:unused@db:5432/booktrade'}, False),
    ({'DATABASE_URL': 'postgresql+asyncpg://booktrade_demo:unused@db:5432/booktrade'}, False),
    ({'DATABASE_URL': 'postgresql+asyncpg://postgres:unused@db:5432/booktrade_demo'}, False),
    ({'DATABASE_URL': 'postgresql+asyncpg://booktrade_demo:unused@remote:5432/booktrade_demo'}, False),
    ({'DATABASE_URL': 'postgresql+asyncpg://booktrade_demo:unused@db:5432/booktrade_demo?host=remote'}, False),
    ({'REDIS_URL': 'redis://redis-critical:6379/15'}, False),
    ({'REDIS_URL': 'redis://remote:6379/0'}, False),
    ({'REDIS_KEY_PREFIX': 'booktrade:demo:production:'}, False),
    ({'REDIS_KEY_PREFIX': 'booktrade:test:'}, False),
])
def test_demo_gate_is_explicit_and_fail_closed(monkeypatch, change, allowed):
    config = dict(FLASH_SALE_DEMO_MODE=True, FLASH_SALE_TEST_MODE=False,
                  DATABASE_URL='postgresql+asyncpg://booktrade_demo:unused@db:5432/booktrade_demo',
                  REDIS_URL='redis://redis-critical:6379/0', REDIS_KEY_PREFIX='booktrade:demo:')
    for key, value in (config | change).items():
        monkeypatch.setattr(Config, key, value)
    assert isolated_mode() is allowed
