"""Shared pytest configuration and fixtures for BT3 microservice unit, integration & concurrency suites."""

from __future__ import annotations

from pathlib import Path
import shutil
import subprocess
import sys

import pytest

ROOT = Path(__file__).resolve().parents[2]
LIBS = ROOT / "libs"
for path_entry in (str(ROOT), str(LIBS)):
    if path_entry not in sys.path:
        sys.path.insert(0, path_entry)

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
    """Clear single-IP (127.0.0.1) Auth rate-limit counters between test functions when WSL stack is active."""
    if shutil.which("wsl.exe") is not None:
        try:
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
        except OSError:
            pass
    yield
