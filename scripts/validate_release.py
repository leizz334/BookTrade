"""Validate release contracts without starting services or mutating runtime data."""

from __future__ import annotations

import json
from pathlib import Path
import re
from urllib.parse import unquote, urlsplit

from dotenv import dotenv_values
import yaml

ROOT = Path(__file__).resolve().parents[1]


def local_links(markdown: str) -> list[str]:
    """Return local Markdown link/image paths (fragments are checked as files)."""
    links = re.findall(r'!?\[[^\]]*\]\(([^\s)]+)(?:\s+"[^"]*")?\)', markdown)
    return sorted(
        {
            unquote(urlsplit(link).path)
            for link in links
            if not urlsplit(link).scheme and not link.startswith(("#", "//")) and urlsplit(link).path
        }
    )


def validate(root: Path = ROOT) -> dict:
    errors: list[str] = []
    readme = (root / "README.md").read_text(encoding="utf-8")
    links = local_links(readme)
    for link in links:
        path = (root / link).resolve()
        if not path.is_relative_to(root.resolve()) or not path.exists():
            errors.append(f"Missing or out-of-repository README target: {link}")
        elif path.suffix.lower() in {".jpg", ".jpeg", ".png"}:
            data = path.read_bytes()
            if not (data.startswith(b"\xff\xd8\xff") or data.startswith(b"\x89PNG\r\n\x1a\n")):
                errors.append(f"Invalid screenshot signature: {link}")
    images = [link for link in links if Path(link).suffix.lower() in {".jpg", ".jpeg", ".png"}]
    if len(images) < 4:
        errors.append("README must reference real storefront, order, flash and observability screenshots")

    for name in (".env.example", ".env.compose.example", "deploy/bt3/.env.bt3.example"):
        values = dotenv_values(root / name)
        for flag in ("FLASH_SALE_TEST_MODE", "FLASH_SALE_DEMO_MODE"):
            if str(values.get(flag, "")).lower() != "false":
                errors.append(f"{name}: {flag} must default to false")
        for key in (
            "JWT_SECRET",
            "POSTGRES_PASSWORD",
            "BT3_POSTGRES_ADMIN_PASSWORD",
            "BT3_AUTH_DB_PASSWORD",
            "BT3_CATALOG_DB_PASSWORD",
            "BT3_INVENTORY_DB_PASSWORD",
            "BT3_ORDER_DB_PASSWORD",
            "BT3_RABBITMQ_PASSWORD",
            "INTERNAL_SERVICE_SECRET",
            "SIMULATED_PAYMENT_SECRET",
        ):
            if values.get(key):
                errors.append(f"{name}: {key} must not contain a password or secret")

    compose = (root / "compose.yml").read_text(encoding="utf-8")
    for flag in ("FLASH_SALE_TEST_MODE", "FLASH_SALE_DEMO_MODE"):
        if f"${{{flag}:-false}}" not in compose:
            errors.append(f"Compose must default {flag} to false")

    bt3_compose = (root / "deploy/bt3/compose.bt3.yml").read_text(encoding="utf-8")
    for flag in ("BT3_FLASH_SALE_TEST_MODE", "BT3_FLASH_SALE_DEMO_MODE"):
        if f"${{{flag}:-false}}" not in bt3_compose:
            errors.append(f"deploy/bt3/compose.bt3.yml must default {flag} to false")

    for filename in (
        "compose.yml",
        "compose.demo.yml",
        "compose.demo-monitoring.yml",
        "deploy/bt3/compose.bt3.yml",
        "deploy/bt3/compose.bt3-demo.yml",
    ):
        document = yaml.safe_load((root / filename).read_text(encoding="utf-8"))
        if not isinstance(document.get("services"), dict):
            errors.append(f"{filename}: missing services")

    for filename in ("ci.yml", "backend-integration.yml"):
        workflow = yaml.load((root / ".github/workflows" / filename).read_text(encoding="utf-8"), Loader=yaml.BaseLoader)
        if workflow.get("permissions") != {"contents": "read"}:
            errors.append(f"{filename}: expected read-only repository permissions")
        if "pull_request_target" in workflow.get("on", {}):
            errors.append(f"{filename}: privileged PR execution is not allowed")
        for job in workflow.get("jobs", {}).values():
            for step in job.get("steps", []):
                action = step.get("uses")
                if action and not re.fullmatch(r"actions/[a-z-]+@[0-9a-f]{40}", action):
                    errors.append(f"{filename}: actions must use full immutable commit SHAs")
    integration = yaml.load(
        (root / ".github/workflows/backend-integration.yml").read_text(encoding="utf-8"),
        Loader=yaml.BaseLoader,
    )
    if set(integration.get("on", {})) != {"workflow_dispatch"}:
        errors.append("Full backend integration must remain opt-in for this release")

    for line in (root / "requirements.txt").read_text(encoding="utf-8").splitlines():
        if line.strip() and not line.startswith("#") and not re.fullmatch(r"[A-Za-z0-9_.\[\],-]+==[A-Za-z0-9_.+-]+", line):
            errors.append("Production direct Python dependencies must be version-pinned")
    package = json.loads((root / "frontend/package.json").read_text(encoding="utf-8"))
    lock = json.loads((root / "frontend/package-lock.json").read_text(encoding="utf-8"))
    for kind in ("dependencies", "devDependencies"):
        if package.get(kind) != lock.get("packages", {}).get("", {}).get(kind):
            errors.append(f"package-lock.json does not match package.json {kind}")

    cov = json.loads((root / "docs/evidence/bt3-core-coverage.json").read_text(encoding="utf-8"))
    pct = float(cov.get("totals", {}).get("percent_covered", 0.0))
    if pct < 80.0:
        errors.append(f"BT3 core business coverage below 80%: {pct:.2f}%")

    rec = json.loads((root / "docs/evidence/bt3-demo-reconciliation.json").read_text(encoding="utf-8"))
    rec_ok = bool(rec.get("ok") or rec.get("idempotent_replay", {}).get("ok"))
    if not rec_ok:
        errors.append("Retained demo snapshot migration reconciliation is not ok")

    browser = json.loads((root / "docs/evidence/bt3-browser-acceptance.json").read_text(encoding="utf-8"))
    if not browser.get("passed") or len(browser.get("checks", [])) != 7 or not all(
        c.get("passed") for c in browser["checks"]
    ):
        errors.append("Retained BT3 browser acceptance does not report seven successful checks")

    perf = json.loads((root / "docs/performance/raw/matrix-summary.json").read_text(encoding="utf-8"))
    for exp_key in (
        "E1_overall_architecture",
        "E2_cache_and_origin",
        "E3_ordinary_transactions",
        "E4_flash_sales",
        "E5_scale_out",
        "E6_fault_isolation",
    ):
        if exp_key not in perf:
            errors.append(f"Missing formal benchmark group in matrix-summary.json: {exp_key}")

    return {
        "passed": not errors,
        "readme_local_targets": len(links),
        "screenshots": len(images),
        "bt3_evidence": {
            "core_coverage_pct": round(pct, 2),
            "demo_reconciliation": rec_ok,
            "live_browser_checks": len(browser.get("checks", [])),
            "benchmark_groups": 6,
        },
        "errors": errors,
    }


if __name__ == "__main__":
    report = validate()
    print(json.dumps(report, ensure_ascii=False))
    raise SystemExit(0 if report["passed"] else 1)
