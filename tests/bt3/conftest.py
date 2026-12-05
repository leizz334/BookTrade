"""Shared pytest hooks for BT3 live integration tests.

Resets ONLY the scoped auth rate-limit counter keys (booktrade:bt3:auth:rate:*) between test
functions so consecutive integration tests from 127.0.0.1 do not trip the real 20/300s signup IP
rate limit while keeping rate-limit enforcement 100% active inside every test.
Never runs FLUSHDB/FLUSHALL or touches any other Redis namespace.
"""

from __future__ import annotations

import subprocess

import pytest

WSL = ["wsl.exe", "-d", "Ubuntu-24.04", "-u", "root", "--exec"]


def _clear_bt3_rate_limit_keys() -> None:
    cmd = [
        *WSL,
        "docker",
        "exec",
        "booktrade-bt3-redis-critical-1",
        "sh",
        "-c",
        'redis-cli --scan --pattern "booktrade:bt3:auth:limit:v1:*" | xargs -r redis-cli DEL >/dev/null',
    ]
    subprocess.run(cmd, encoding="utf-8", errors="replace", capture_output=True, check=False)


@pytest.fixture(autouse=True)
def _reset_bt3_auth_rate_limits():
    _clear_bt3_rate_limit_keys()
    yield
