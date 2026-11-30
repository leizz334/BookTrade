"""Verify the retained demo stop/start without resetting data or restarting other projects.

Dedicated Windows booktrade Python only. Records hashes/counts/status, never secrets.
The final state is the persistent, single-API lightweight mode with flash disabled.
"""
import argparse
from datetime import UTC, datetime
import json
from pathlib import Path
import subprocess
from urllib.request import ProxyHandler, build_opener

ROOT = Path(__file__).resolve().parents[1]
WSL = ['wsl.exe', '-d', 'Ubuntu-24.04', '-u', 'root', '--exec']


def capture(args):
    result = subprocess.run(args, cwd=ROOT, check=True, capture_output=True)
    return result.stdout.decode('utf-8').strip()


def containers():
    ids = capture([*WSL, 'docker', 'ps', '-aq']).splitlines()
    rows = json.loads(capture([*WSL, 'docker', 'inspect', *ids]))
    return {row['Name'].lstrip('/'): dict(
        running=row['State']['Running'], started_at=row['State']['StartedAt'],
        exit_code=row['State']['ExitCode'], health=row['State'].get('Health', {}).get('Status'),
        oom_killed=row['State']['OOMKilled'], image=row['Image'],
    ) for row in rows}


def audit():
    repo = capture([*WSL, 'wslpath', '-a', ROOT.as_posix()])
    output = capture([*WSL, 'bash', repo + '/scripts/demo.sh', 'check'])
    return json.loads(next(line for line in output.splitlines() if line.startswith('{"consistency"')))


def main(action):
    output = ROOT / 'docs/demo-catalog/d5-runtime-verification.json'
    if output.exists():
        raise RuntimeError('Preserve existing runtime evidence; choose a new output path for another verification.')
    checkpoint = ROOT / 'docs/demo-catalog/d5-runtime-before-restart.json'
    if action == 'before':
        if checkpoint.exists():
            raise RuntimeError('Preserve the existing restart checkpoint.')
        checkpoint.write_text(json.dumps(dict(containers=containers(), audit=audit()), indent=2) + chr(10), encoding='utf-8')
        print('Saved restart checkpoint. Stop/Start with scripts/demo.ps1, then run after.')
        return
    before_state = json.loads(checkpoint.read_text(encoding='utf-8'))
    before_containers, before = before_state['containers'], before_state['audit']
    after = audit()
    final = containers()
    unrelated = [name for name in before_containers if not name.startswith('booktrade-m5-verify-')]
    assert all(final[name] == before_containers[name] for name in unrelated), 'Unrelated container state changed'
    assert before['counts'] == after['counts']
    assert before['fingerprints'] == after['fingerprints'], 'Existing SQL columns changed across restart'
    assert before['order_states'] == after['order_states']
    assert before['consistency'] == after['consistency']
    assert after['consistency']['baseline_inventory_delta'] == 0
    assert not any(after['consistency']['violations'].values())
    assert all(after['rankings'][window]['members'] >= 40 for window in ('day', 'week'))
    api = [name for name, row in final.items() if name.startswith('booktrade-m5-verify-web-') and row['running']]
    assert len(api) == 1
    assert not any(row['running'] for name, row in final.items() if name in (
        'booktrade-m5-verify-stream-1', 'booktrade-m5-verify-observer-1',
        'booktrade-m5-verify-prometheus-1', 'booktrade-m5-verify-grafana-1'))
    assert not any(row['running'] for name, row in final.items() if name.startswith('booktrade-demo-regression-'))
    client = build_opener(ProxyHandler({}))
    checks = {}
    for path in ('/', '/books', '/flash-sales', '/health/ready', '/api/v1/openapi.json', '/api/v1/docs'):
        with client.open('http://127.0.0.1:5181' + path, timeout=10) as response:
            checks[path] = response.status
            assert response.status == 200
    with client.open('http://127.0.0.1:5181/api/v1/flash-sales/capabilities', timeout=5) as response:
        assert json.load(response)['test_purchases'] is False
    state = capture(['powershell.exe', '-NoProfile', '-NonInteractive', '-Command',
                     '(Get-ScheduledTask -TaskName BookTrade-Demo).State'])
    assert state == 'Running'
    report = dict(recorded_at=datetime.now(UTC).isoformat(), passed=True, http=checks,
                  task_state=state, single_api=True, default_flash_disabled=True,
                  seeded_sql_hashes_unchanged=True, all_order_state_counts_unchanged=True,
                  regression_containers_stopped=True, unrelated_container_states_unchanged=True,
                  before=before, after=after,
                  containers={name: row for name, row in final.items() if name.startswith('booktrade-')})
    output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    print('PASS persistent stop/start, SQL hashes/order counts, default-disabled single API, HTTP readiness; unrelated containers unchanged.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('before', 'after'))
    main(parser.parse_args().action)
