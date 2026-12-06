"""Shared pytest fixtures for BT3 microservice integration & concurrency suites.

Provides inter-test isolation for the single-IP (`127.0.0.1`) Auth sliding-window rate-limit keys
(`booktrade:bt3:auth:limit:v1:*`) so rate-limit tests in one test function do not starve user signup
in subsequent test modules, without modifying rate-limit behavior within any individual test.
"""

from __future__ import annotations

import subprocess

import pytest

WSL = ["wsl.exe", "-d", "Ubuntu-24.04", "-u", "root", "--exec"]

_CLEAR_AUTH_LIMIT_LUA = (
    "local cur='0'; local deleted=0; "
    "repeat local r=redis.call('SCAN', cur, 'MATCH', ARGV[1], 'COUNT', 200); "
    "cur=r[1]; local ks=r[2]; "
    "if #ks>0 then deleted=deleted+redis.call('DEL', unpack(ks)) end; "
    "until cur=='0'; return deleted"
)


@pytest.fixture(autouse=True)
def _reset_bt3_auth_rate_limit_between_tests():
    subprocess.run(
        [
            *WSL,
            "docker",
            "exec",
            "booktrade-bt3-redis-critical-1",
            "redis-cli",
            "EVAL",
            _CLEAR_AUTH_LIMIT_LUA,
            "0",
            "booktrade:bt3:*limit:v1:*",
        ],
        capture_output=True,
        check=False,
    )
    yield
