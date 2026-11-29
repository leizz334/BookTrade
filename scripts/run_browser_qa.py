"""Start loopback Vue/Uvicorn and run Playwright on a unique .env.test fixture."""
import argparse
import os
import secrets
import socket
import subprocess
import sys
import time
from pathlib import Path
from urllib.error import URLError
from urllib.request import ProxyHandler, build_opener

from benchmarks.load_contracts import isolated_endpoints
from src.config import Config


def port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


def ready(url, process):
    client = build_opener(ProxyHandler({}))
    until = time.monotonic() + 30
    while time.monotonic() < until and process.poll() is None:
        try:
            with client.open(url, timeout=2) as response:
                if response.status == 200:
                    return
        except (URLError, TimeoutError):
            time.sleep(.25)
    raise RuntimeError(f'Failed readiness at {url}')


def run(args):
    isolated_endpoints(Config.DATABASE_URL, Config.REDIS_URL, Config.REDIS_KEY_PREFIX)
    fixture = Path('frontend/.e2e-fixture.json')
    if fixture.exists():
        raise RuntimeError('Existing E2E fixture must be inspected and cleaned before starting')
    backend, frontend = port(), port()
    target, site = f'http://127.0.0.1:{backend}', f'http://127.0.0.1:{frontend}'
    env = {**os.environ, 'REDIS_KEY_PREFIX': 'booktrade:test:frontend:' + secrets.token_hex(6) + ':',
           'FLASH_SALE_TEST_MODE': 'true', 'SIMULATED_PAYMENT_SECRET': secrets.token_hex(32),
           'PUBLIC_BASE_URL': site, 'BOOKTRADE_E2E_URL': site, 'BOOKTRADE_FIXTURE_PYTHON': sys.executable,
           'BACKEND_URL': target, 'PYTHONUTF8': '1'}
    fixtures = [sys.executable, '-m', 'frontend.e2e.fixtures']
    servers = []
    try:
        subprocess.run([*fixtures, 'seed'], env=env, check=True)
        api = subprocess.Popen([sys.executable, '-m', 'uvicorn', 'src:app', '--host', '127.0.0.1',
                                '--port', str(backend), '--no-proxy-headers', '--no-access-log'], env=env)
        servers.append(api)
        ready(target + '/health/ready', api)
        ui = subprocess.Popen(['node', 'node_modules/vite/bin/vite.js', '--host', '127.0.0.1', '--port',
                               str(frontend), '--strictPort'], cwd='frontend', env=env)
        servers.append(ui)
        ready(site, ui)
        test = ['node', 'node_modules/@playwright/test/cli.js', 'test', '--reporter=line']
        if args.grep:
            test += ['--grep', args.grep]
        subprocess.run(test, cwd='frontend', env=env, check=True)
    finally:
        for process in reversed(servers):
            if process.poll() is None:
                process.terminate()
            process.wait(timeout=10)
        if fixture.exists():
            subprocess.run([*fixtures, 'cleanup'], env=env, check=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--grep')
    run(parser.parse_args())
