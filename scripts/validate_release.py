"""Validate release-only contracts without starting services or changing data."""
from __future__ import annotations

import json
from pathlib import Path
import re
from urllib.parse import unquote, urlsplit
import xml.etree.ElementTree as ET

from dotenv import dotenv_values
import yaml

ROOT = Path(__file__).resolve().parents[1]


def local_links(markdown: str) -> list[str]:
    """Return local Markdown link/image paths (fragments are checked as files)."""
    links = re.findall(r'!?\[[^\]]*\]\(([^\s)]+)(?:\s+"[^"]*")?\)', markdown)
    return sorted({unquote(urlsplit(link).path) for link in links
                   if not urlsplit(link).scheme and not link.startswith(('#', '//'))
                   and urlsplit(link).path})


def validate(root: Path = ROOT) -> dict:
    errors: list[str] = []
    readme = (root / 'README.md').read_text(encoding='utf-8')
    links = local_links(readme)
    for link in links:
        path = (root / link).resolve()
        if not path.is_relative_to(root.resolve()) or not path.exists():
            errors.append(f'Missing or out-of-repository README target: {link}')
        elif path.suffix.lower() in {'.jpg', '.jpeg', '.png'}:
            data = path.read_bytes()
            if not (data.startswith(b'\xff\xd8\xff') or data.startswith(b'\x89PNG\r\n\x1a\n')):
                errors.append(f'Invalid screenshot signature: {link}')
    images = [link for link in links if Path(link).suffix.lower() in {'.jpg', '.jpeg', '.png'}]
    if len(images) < 4:
        errors.append('README must reference the real home, catalog, flash and order screenshots')

    for name in ('.env.example', '.env.compose.example'):
        values = dotenv_values(root / name)
        for flag in ('FLASH_SALE_TEST_MODE', 'FLASH_SALE_DEMO_MODE'):
            if str(values.get(flag, '')).lower() != 'false':
                errors.append(f'{name}: {flag} must default to false')
        for key in ('JWT_SECRET', 'POSTGRES_PASSWORD'):
            if values.get(key):
                errors.append(f'{name}: {key} must not contain a password or secret')
    compose = (root / 'compose.yml').read_text(encoding='utf-8')
    for flag in ('FLASH_SALE_TEST_MODE', 'FLASH_SALE_DEMO_MODE'):
        if f'${{{flag}:-false}}' not in compose:
            errors.append(f'Compose must default {flag} to false')
    for filename in ('compose.yml', 'compose.demo.yml', 'compose.demo-test.yml', 'compose.demo-monitoring.yml'):
        document = yaml.safe_load((root / filename).read_text(encoding='utf-8'))
        if not isinstance(document.get('services'), dict):
            errors.append(f'{filename}: missing services')

    for filename in ('ci.yml', 'backend-integration.yml'):
        workflow = yaml.load((root / '.github/workflows' / filename).read_text(encoding='utf-8'), Loader=yaml.BaseLoader)
        if workflow.get('permissions') != {'contents': 'read'}:
            errors.append(f'{filename}: expected read-only repository permissions')
        if 'pull_request_target' in workflow.get('on', {}):
            errors.append(f'{filename}: privileged PR execution is not allowed')
        for job in workflow.get('jobs', {}).values():
            for step in job.get('steps', []):
                action = step.get('uses')
                if action and not re.fullmatch(r'actions/[a-z-]+@[0-9a-f]{40}', action):
                    errors.append(f'{filename}: actions must use full immutable commit SHAs')
    integration = yaml.load((root / '.github/workflows/backend-integration.yml').read_text(encoding='utf-8'), Loader=yaml.BaseLoader)
    if set(integration.get('on', {})) != {'workflow_dispatch'}:
        errors.append('Full backend integration must remain opt-in for this release')

    for line in (root / 'requirements.txt').read_text(encoding='utf-8').splitlines():
        if line.strip() and not line.startswith('#') and not re.fullmatch(r'[A-Za-z0-9_.\[\],-]+==[A-Za-z0-9_.+-]+', line):
            errors.append('Production direct Python dependencies must be version-pinned')
    package = json.loads((root / 'frontend/package.json').read_text(encoding='utf-8'))
    lock = json.loads((root / 'frontend/package-lock.json').read_text(encoding='utf-8'))
    for kind in ('dependencies', 'devDependencies'):
        if package.get(kind) != lock.get('packages', {}).get('', {}).get(kind):
            errors.append(f'package-lock.json does not match package.json {kind}')

    suite = ET.parse(root / 'docs/demo-catalog/d5-backend-regression.xml').getroot().find('testsuite')
    if suite is None or any(suite.get(key) != str(value) for key, value in {'tests': 182, 'failures': 0, 'errors': 0, 'skipped': 0}.items()):
        errors.append('Retained backend JUnit evidence does not match the 182-test baseline')
    evidence = json.loads((root / 'docs/demo-catalog/d5-acceptance.json').read_text(encoding='utf-8'))
    if not evidence.get('passed') or evidence.get('frontend_unit_tests') != 38:
        errors.append('Retained frontend baseline does not report 38 passing unit tests')
    browser = json.loads((root / 'docs/demo-catalog/flash-browser-acceptance.json').read_text(encoding='utf-8'))
    if not browser.get('passed') or len(browser.get('checks', [])) != 9 or not all(check.get('passed') for check in browser['checks']):
        errors.append('Retained live-browser evidence does not report nine successful checks')
    playwright = json.loads((root / 'docs/demo-catalog/flash-playwright-summary.json').read_text(encoding='utf-8'))
    if not playwright.get('passed') or playwright.get('tests') != 6:
        errors.append('Retained Playwright evidence does not report six passing tests')
    return {'passed': not errors, 'readme_local_targets': len(links), 'screenshots': len(images),
            'retained_baseline': {'backend': 182, 'frontend': 38, 'playwright': 6, 'live_browser': 9},
            'errors': errors}


if __name__ == '__main__':
    report = validate()
    print(json.dumps(report, ensure_ascii=False))
    raise SystemExit(0 if report['passed'] else 1)
