"""Read-only release checks. Never print credentials or execute inspected blobs."""
from __future__ import annotations

import argparse
from datetime import UTC, datetime
import json
from pathlib import Path
import re
import subprocess
import sys
from urllib.parse import quote, unquote, urlsplit

from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parents[1]
PATTERNS = {
    'github_token': re.compile(rb'\b(?:gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{50,})\b'),
    'aws_access_key': re.compile(rb'\b(?:AKIA|ASIA)[A-Z0-9]{16}\b'),
    'private_key': re.compile(rb'-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----'),
    'jwt_token': re.compile(rb'\beyJ[A-Za-z0-9_-]{12,}\.[A-Za-z0-9_-]{12,}\.[A-Za-z0-9_-]{16,}\b'),
}
PRIVATE_FILE = re.compile(r'(^|/)(\.env(?:\..*)?|credentials\.json|\.e2e-fixture\.json|[^/]+\.(?:pem|key|p12|pfx|ppk))$')
ARTIFACT = re.compile(r'(^|/)(?:node_modules|__pycache__|\.pytest_cache|\.ruff_cache|playwright-report|test-results)(/|$)|\.(?:pyc|dump|backup|sqlite3?|db|log)$')


def git(*args: str) -> bytes:
    return subprocess.check_output(['git', *args], cwd=ROOT)


def is_private_file(name: str) -> bool:
    return bool(PRIVATE_FILE.search(name)) and not name.endswith('.example')


def credential_values(settings: dict) -> set[bytes]:
    """Include URL passwords independently of full DSNs and encoded variants."""
    values: set[str] = set()
    for key, value in settings.items():
        if not isinstance(value, str) or not value:
            continue
        upper = key.upper()
        if any(word in upper for word in ('PASSWORD', 'SECRET', 'API_KEY', 'ACCESS_TOKEN')):
            values.add(value)
        if upper.endswith('_URL'):
            try:
                password = urlsplit(value).password
            except ValueError:
                password = None
            if password:
                values.update((value, password, unquote(password)))
    return {variant.encode() for value in values if len(value) >= 8
            for variant in (value, quote(value, safe=''))}


def private_values() -> set[bytes]:
    values: set[bytes] = set()
    for path in ROOT.glob('.env*'):
        if path.is_file() and not path.name.endswith('.example'):
            values.update(credential_values(dict(dotenv_values(path))))
    return values


def detect(data: bytes, known: set[bytes]) -> list[str]:
    kinds = [name for name, pattern in PATTERNS.items() if pattern.search(data)]
    if any(secret in data for secret in known):
        kinds.append('actual_local_private_value')
    return kinds


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--history', action='store_true', help='Inspect every blob and commit reachable from HEAD')
    parser.add_argument('--private-values-stdin', action='store_true', help='Additional private settings as a JSON object or values array on stdin')
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    known = private_values()
    if args.private_values_stdin:
        extra = json.load(sys.stdin)
        if isinstance(extra, dict):
            known.update(credential_values(extra))
        elif isinstance(extra, list):
            known.update(value.encode() for value in extra if isinstance(value, str) and len(value) >= 8)
        else:
            parser.error('Private input must be a JSON settings object or array')
    findings: list[dict] = []
    inspected = 0

    def inspect(label: str, data: bytes) -> None:
        nonlocal inspected
        inspected += 1
        kinds = detect(data, known)
        if kinds:
            findings.append({'location': label, 'kinds': kinds})

    tracked = set(filter(None, git('ls-files', '-z').decode('utf-8').split('\0')))
    untracked = set(filter(None, git('ls-files', '--others', '--exclude-standard', '-z').decode('utf-8').split('\0')))
    for name in sorted(tracked | untracked):
        if is_private_file(name):
            findings.append({'location': name, 'kinds': ['private_file_not_excluded']})
        if name in tracked and ARTIFACT.search(name):
            findings.append({'location': name, 'kinds': ['runtime_artifact_tracked']})
        path = ROOT / name
        if path.is_file():
            inspect(name, path.read_bytes())

    # Scan the index separately, so an unstaged sanitization cannot hide a staged secret.
    staged = git('ls-files', '--stage', '-z').decode('utf-8').split('\0')
    index_blobs = 0
    for item in filter(None, staged):
        metadata, name = item.split('\t', 1)
        mode, oid, stage = metadata.split()
        if stage != '0':
            findings.append({'location': name, 'kinds': ['unmerged_index']})
            continue
        inspect(f'index:{name}', git('cat-file', 'blob', oid))
        index_blobs += 1

    blobs = commits = 0
    if args.history:
        objects = git('rev-list', '--objects', 'HEAD').decode('utf-8').splitlines()
        process = subprocess.Popen(['git', 'cat-file', '--batch'], cwd=ROOT,
                                   stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        try:
            for item in objects:
                oid, _, name = item.partition(' ')
                process.stdin.write((oid + '\n').encode())
                process.stdin.flush()
                header = process.stdout.readline().split()
                if len(header) != 3:
                    raise RuntimeError('Could not read a reachable Git object')
                size = int(header[2])
                data = process.stdout.read(size)
                process.stdout.read(1)
                if len(data) != size:
                    raise RuntimeError('Git returned an incomplete object')
                if header[1] == b'blob':
                    if is_private_file(name):
                        findings.append({'location': f'{oid}:{name}', 'kinds': ['private_file_in_history']})
                    inspect(f'{oid}:{name}', data)
                    blobs += 1
                elif header[1] == b'commit':
                    inspect(f'commit:{oid}', data)
                    commits += 1
        finally:
            process.stdin.close()
            process.stdout.close()
            process.wait(timeout=10)
    report = dict(recorded_at=datetime.now(UTC).isoformat(), head=git('rev-parse', 'HEAD').decode().strip(),
                  history_scanned=args.history, history_blobs=blobs, history_commits=commits,
                  index_blobs=index_blobs, untracked_files=len(untracked), inspected_files_and_objects=inspected,
                  private_value_variants_checked=len(known), findings=findings, passed=not findings,
                  limits='Token-pattern and known-private-value scan, including DSN passwords; not a guarantee against unknown credentials or secrets embedded in images. README images were visually reviewed separately.')
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(report, ensure_ascii=False))
    return 1 if findings else 0


if __name__ == '__main__':
    raise SystemExit(main())
