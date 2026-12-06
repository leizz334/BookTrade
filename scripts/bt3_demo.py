"""Manage the isolated BookTrade BT3 4-service demo environment (project: booktrade-bt3-demo).

- Serves built Vue storefront + Nginx API gateway on http://127.0.0.1:5182.
- Completely isolated from original monolith demo (5181 / booktrade-m5-verify_*) and
  BT3 regression stack (18180 / booktrade-bt3_*).
- Persists private env under WSL /home/panda/.booktrade-bt3-demo.env (0600) and Ed25519 keys
  under /home/panda/.booktrade-bt3-demo-keys/.
- Flash purchases are FAIL-CLOSED by default (BT3_FLASH_SALE_DEMO_MODE=false) and can only
  be explicitly enabled via `flash-on` inside this isolated demo stack.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import secrets
import subprocess
import time
from urllib.request import ProxyHandler, build_opener

ROOT = Path(__file__).resolve().parents[1]
PROJECT = "booktrade-bt3-demo"
PRIVATE_ENV = "/home/panda/.booktrade-bt3-demo.env"
KEYS_DIR = "/home/panda/.booktrade-bt3-demo-keys"
SNAPSHOT_FILE = "/home/panda/.booktrade-bt3-demo-snapshot.json"
MONOLITH_DEMO_ENV = "/home/panda/.booktrade-demo.env"
MONOLITH_DB_CONTAINER = "booktrade-m5-verify-db-1"
COMPOSE_BASE = "deploy/bt3/compose.bt3.yml"
COMPOSE_DEMO = "deploy/bt3/compose.bt3-demo.yml"
WSL = ["wsl.exe", "-d", "Ubuntu-24.04", "-u", "root", "--exec"]


def wsl_repo_path() -> str:
    return subprocess.check_output([*WSL, "wslpath", "-a", ROOT.as_posix()], text=True).strip()


def _generate_ed25519_keypair() -> tuple[str, str]:
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

    priv = Ed25519PrivateKey.generate()
    priv_pem = priv.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode("ascii")
    pub_pem = priv.public_key().public_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PublicFormat.SubjectPublicKeyInfo,
    ).decode("ascii")
    return priv_pem, pub_pem


def ensure_demo_env_and_keys(*, flash_demo_mode: bool | None = None) -> dict[str, str]:
    priv_pem, pub_pem = _generate_ed25519_keypair()
    defaults = {
        "BT3_POSTGRES_ADMIN_USER": "bt3_admin",
        "BT3_POSTGRES_ADMIN_PASSWORD": secrets.token_urlsafe(24),
        "BT3_COMPAT_DB_PASSWORD": secrets.token_urlsafe(24),
        "BT3_AUTH_DB_PASSWORD": secrets.token_urlsafe(24),
        "BT3_CATALOG_DB_PASSWORD": secrets.token_urlsafe(24),
        "BT3_TRADE_DB_PASSWORD": secrets.token_urlsafe(24),
        "BT3_INVENTORY_DB_PASSWORD": secrets.token_urlsafe(24),
        "BT3_ORDER_DB_PASSWORD": secrets.token_urlsafe(24),
        "BT3_REDIS_KEY_PREFIX": "booktrade:bt3:demo:",
        "BT3_RABBITMQ_USER": "bt3_mq",
        "BT3_RABBITMQ_PASSWORD": secrets.token_urlsafe(24),
        "BT3_GATEWAY_PORT": "5182",
        "BT3_JAEGER_PORT": "16687",
        "BT3_PROMETHEUS_PORT": "19091",
        "BT3_GRAFANA_PORT": "13001",
        "BT3_PROXY_SUBNET": "172.30.84.0/24",
        "BT3_PROXY_DYNAMIC_RANGE": "172.30.84.128/25",
        "BT3_PROXY_ADDRESS": "172.30.84.2",
        "JWT_SECRET": secrets.token_urlsafe(32),
        "EMAIL_TOKEN_SECRET": secrets.token_urlsafe(32),
        "CATALOG_TELEMETRY_SECRET": secrets.token_urlsafe(32),
        "INTERNAL_SERVICE_SECRET": secrets.token_urlsafe(32),
        "SIMULATED_PAYMENT_SECRET": secrets.token_urlsafe(32),
        "BT3_KEYS_DIR": KEYS_DIR,
        "JWT_KEY_ID": "bt3-demo-ed25519-v1",
        "JWT_ACCESS_TOKEN_TTL_SECONDS": "900",
        "BOOK_UV_ENABLED": "true",
        "BT3_FLASH_SALE_TEST_MODE": "false",
        "BT3_FLASH_SALE_DEMO_MODE": "false",
        "FLASH_SALE_TEST_MODE": "false",
        "FLASH_SALE_DEMO_MODE": "false",
        "BT3_GRAFANA_ADMIN_USER": "bt3_viewer",
        "BT3_GRAFANA_ADMIN_PASSWORD": secrets.token_urlsafe(24),
    }
    payload = json.dumps(
        {
            "env_path": PRIVATE_ENV,
            "monolith_env": MONOLITH_DEMO_ENV,
            "keys_dir": KEYS_DIR,
            "defaults": defaults,
            "private_pem": priv_pem,
            "public_pem": pub_pem,
            "flash_demo_mode": flash_demo_mode,
        }
    )
    remote = r"""
import json, os, sys
from pathlib import Path

cfg = json.loads(sys.stdin.read())
env_path = Path(cfg["env_path"])
mono_path = Path(cfg["monolith_env"])
keys_dir = Path(cfg["keys_dir"])
defaults = dict(cfg["defaults"])

if mono_path.exists():
    mono_kv = dict(
        line.split("=", 1)
        for line in mono_path.read_text(encoding="utf-8").splitlines()
        if line and not line.lstrip().startswith("#") and "=" in line
    )
    if "BOOKTRADE_DEMO_PASSWORD" in mono_kv:
        defaults["BOOKTRADE_DEMO_PASSWORD"] = mono_kv["BOOKTRADE_DEMO_PASSWORD"]

existing = {}
if env_path.exists():
    for line in env_path.read_text(encoding="utf-8").splitlines():
        if line and not line.lstrip().startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            existing[k.strip()] = v
    status_env = "preserved"
else:
    status_env = "created"

merged = dict(defaults)
merged.update(existing)
# Enforce immutable isolation invariants on demo env
merged["BT3_REDIS_KEY_PREFIX"] = "booktrade:bt3:demo:"
merged["BT3_FLASH_SALE_TEST_MODE"] = "false"
merged["FLASH_SALE_TEST_MODE"] = "false"
if cfg["flash_demo_mode"] is not None:
    val = "true" if cfg["flash_demo_mode"] else "false"
    merged["BT3_FLASH_SALE_DEMO_MODE"] = val
    merged["FLASH_SALE_DEMO_MODE"] = val

tmp = env_path.with_suffix(".tmp")
fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
try:
    os.write(fd, "".join(f"{k}={v}\n" for k, v in merged.items()).encode("utf-8"))
finally:
    os.close(fd)
os.replace(tmp, env_path)
os.chmod(env_path, 0o600)

keys_dir.mkdir(parents=True, exist_ok=True)
os.chmod(keys_dir, 0o755)
priv_path = keys_dir / "auth_ed25519_private.pem"
pub_path = keys_dir / "auth_ed25519_public.pem"
if not priv_path.exists():
    fd1 = os.open(priv_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        os.write(fd1, cfg["private_pem"].encode("ascii"))
    finally:
        os.close(fd1)
    os.chown(priv_path, 10001, 10001)
    fd2 = os.open(pub_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    try:
        os.write(fd2, cfg["public_pem"].encode("ascii"))
    finally:
        os.close(fd2)
    status_keys = "created"
else:
    os.chown(priv_path, 10001, 10001)
    os.chmod(priv_path, 0o600)
    os.chmod(pub_path, 0o644)
    status_keys = "preserved"

print(json.dumps({
    "env": status_env,
    "keys": status_keys,
    "gateway_port": merged.get("BT3_GATEWAY_PORT", "5182"),
    "flash_demo_mode": merged.get("BT3_FLASH_SALE_DEMO_MODE", "false"),
}))
"""
    out = subprocess.check_output([*WSL, "python3", "-I", "-c", remote], input=payload, text=True).strip()
    return json.loads(out)


def compose_cmd(repo: str, *args: str, profiles: list[str] | None = None) -> list[str]:
    prof: list[str] = []
    for p in profiles or []:
        prof.extend(["--profile", p])
    return [
        *WSL,
        "docker",
        "compose",
        "-p",
        PROJECT,
        "--env-file",
        PRIVATE_ENV,
        "-f",
        f"{repo}/{COMPOSE_BASE}",
        "-f",
        f"{repo}/{COMPOSE_DEMO}",
        *prof,
        *args,
    ]


def _http_get_json(url: str, timeout: float = 3.0) -> dict:
    opener = build_opener(ProxyHandler({}))
    with opener.open(url, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def wait_gateway_ready(port: str = "5182", timeout_sec: float = 45.0) -> dict:
    base = f"http://127.0.0.1:{port}"
    deadline = time.monotonic() + timeout_sec
    last_err = ""
    while time.monotonic() < deadline:
        try:
            gw = _http_get_json(f"{base}/health/ready", timeout=2.0)
            services = {}
            for svc in ("auth", "catalog", "inventory", "order"):
                services[svc] = _http_get_json(f"{base}/health/services/{svc}/ready", timeout=2.0).get("status")
            caps = _http_get_json(f"{base}/api/v1/flash-sales/capabilities", timeout=2.0)
            if gw.get("status") == "ready" and all(v == "ready" for v in services.values()):
                return {"gateway": gw, "services": services, "flash_capabilities": caps}
        except Exception as exc:
            last_err = str(exc)
        time.sleep(0.5)
    raise RuntimeError(f"BT3 Demo gateway at {base} not ready within {timeout_sec}s: {last_err}")


def _run_migration_in_container(*, from_monolith: bool, verify_only: bool = False) -> dict:
    repo = wsl_repo_path()
    remote = r"""
import json, os, subprocess, sys
from pathlib import Path

repo = sys.argv[1]
from_monolith = sys.argv[2] == "1"
verify_only = sys.argv[3] == "1"
snap_path = Path(sys.argv[4])
mono_container = sys.argv[5]
project = sys.argv[6]

demo_env = dict(
    line.split("=", 1)
    for line in Path("/home/panda/.booktrade-bt3-demo.env").read_text(encoding="utf-8").splitlines()
    if line and not line.lstrip().startswith("#") and "=" in line
)

was_running = False
pre_inspect = None
post_inspect = None

if from_monolith:
    mono_env = dict(
        line.split("=", 1)
        for line in Path("/home/panda/.booktrade-demo.env").read_text(encoding="utf-8").splitlines()
        if line and not line.lstrip().startswith("#") and "=" in line
    )
    src_dsn = mono_env["DATABASE_URL"].replace("postgresql+asyncpg://", "postgresql://").replace("@db:", "@127.0.0.1:")
    state = subprocess.check_output(["docker", "inspect", "-f", "{{.State.Running}}", mono_container], text=True).strip()
    was_running = state == "true"
    if not was_running:
        subprocess.run(["docker", "start", mono_container], check=True, stdout=subprocess.DEVNULL)
        for _ in range(25):
            r = subprocess.run(
                ["docker", "exec", mono_container, "pg_isready", "-h", "127.0.0.1", "-d", "booktrade_demo"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            if r.returncode == 0:
                break
            import time; time.sleep(0.5)

    try:
        # Run read-only snapshot extraction inside a throwaway python exec in inventory-worker with host/container bridge:
        # Even simpler and 100% network-free: temporarily mount bt3_migrate_demo.py or pipe to python in inventory-worker
        # after extracting rows via psql/python or connecting on a temporary read-only bridge.
        # Actually, booktrade-bt3-demo-inventory-worker-1 has psycopg2; we can attach mono_container transiently OR
        # run extract via docker run --rm --network container:<mono_container> booktrade-bt3-inventory:local!
        cmd_base = [
            "docker", "run", "--rm", "-u", "0:0",
            "--network", f"container:{mono_container}",
            "-v", f"{repo}/scripts:/work/scripts:ro",
            "-v", "/home/panda:/host_panda",
            "-e", f"BT3_DEMO_SOURCE_DSN={src_dsn}",
            "booktrade-bt3-inventory:local",
            "python", "/work/scripts/bt3_migrate_demo.py",
        ]
        pre_raw = subprocess.check_output([*cmd_base, "--inspect-source"], text=True).strip()
        pre_inspect = json.loads(pre_raw)
        subprocess.check_output([*cmd_base, "--extract-only", f"/host_panda/{snap_path.name}"], text=True)
        post_raw = subprocess.check_output([*cmd_base, "--inspect-source"], text=True).strip()
        post_inspect = json.loads(post_raw)
    finally:
        if not was_running:
            subprocess.run(["docker", "stop", mono_container], check=True, stdout=subprocess.DEVNULL)

    if pre_inspect["fingerprints"] != post_inspect["fingerprints"]:
        raise RuntimeError("Monolith source fingerprints changed unexpectedly!")

if not snap_path.exists():
    raise RuntimeError(f"Snapshot file {snap_path} does not exist; run `migrate` first.")

worker_cmd = [
    "docker", "run", "--rm", "-u", "0:0",
    "--network", f"{project}_bt3_internal",
    "-v", f"{repo}/scripts:/work/scripts:ro",
    "-v", f"{snap_path}:/run/demo_snapshot.json:ro",
    "-e", f"BT3_AUTH_DSN=postgresql://bt3_auth:{demo_env['BT3_AUTH_DB_PASSWORD']}@postgres:5432/auth_db",
    "-e", f"BT3_CATALOG_DSN=postgresql://bt3_catalog:{demo_env['BT3_CATALOG_DB_PASSWORD']}@postgres:5432/catalog_db",
    "-e", f"BT3_INVENTORY_DSN=postgresql://bt3_inventory:{demo_env['BT3_INVENTORY_DB_PASSWORD']}@postgres:5432/inventory_db",
    "-e", f"BT3_ORDER_DSN=postgresql://bt3_order:{demo_env['BT3_ORDER_DB_PASSWORD']}@postgres:5432/order_db",
    "-e", "BT3_CACHE_REDIS_URL=redis://redis-cache:6379/0",
    "-e", f"BT3_REDIS_KEY_PREFIX={demo_env['BT3_REDIS_KEY_PREFIX']}",
    "booktrade-bt3-inventory:local",
    "python", "/work/scripts/bt3_migrate_demo.py",
    "--snapshot-file", "/run/demo_snapshot.json",
]
if verify_only:
    worker_cmd.append("--verify-only")

mig_raw = subprocess.check_output(worker_cmd, text=True).strip()
mig_report = json.loads(mig_raw)
if from_monolith:
    mig_report["monolith_source_unchanged"] = (pre_inspect["fingerprints"] == post_inspect["fingerprints"])
    mig_report["monolith_db_was_running"] = was_running
print(json.dumps(mig_report, ensure_ascii=False))
"""
    out = subprocess.check_output(
        [
            *WSL,
            "python3",
            "-I",
            "-c",
            remote,
            repo,
            "1" if from_monolith else "0",
            "1" if verify_only else "0",
            SNAPSHOT_FILE,
            MONOLITH_DB_CONTAINER,
            PROJECT,
        ],
        text=True,
    ).strip()
    return json.loads(out)


def _run_service_reconciliations() -> dict:
    proj_raw = subprocess.check_output(
        [*WSL, "docker", "exec", f"{PROJECT}-inventory-worker-1", "python", "-m", "services.inventory.projections_cli", "reconcile"],
        text=True,
    ).strip()
    ord_raw = subprocess.check_output(
        [*WSL, "docker", "exec", f"{PROJECT}-order-worker-1", "python", "-m", "services.order.reconcile_cli", "reconcile"],
        text=True,
    ).strip()
    return {
        "projections_reconcile": json.loads(proj_raw.splitlines()[-1]),
        "order_saga_reconcile": json.loads(ord_raw.splitlines()[-1]),
    }


def _warm_demo_flash_activities() -> dict:
    """Ensure ACTIVE demo flash activities have initialized Redis ledgers & Streams when flash-on is enabled."""
    code = r"""
import asyncio, json
from datetime import timedelta
from sqlalchemy import func, select
from bt_common.auth_verify import AuthenticatedActor
from services.inventory.db import get_session_factory
from services.inventory.models import FlashActivityStatus, InventoryFlashActivity, InventoryListing
from services.inventory.flash.maintenance import differences, maintain
from services.inventory.flash.runtime import GROUP, SaleKeys, isolated_mode, redis_client

async def _run():
    if not isolated_mode():
        raise RuntimeError("Inventory isolated_mode() is False; check FLASH_SALE_DEMO_MODE and REDIS_KEY_PREFIX")
    sessions = get_session_factory()
    r = redis_client()
    warmed = []
    try:
        async with sessions() as session:
            now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
            rows = (await session.execute(select(InventoryFlashActivity).order_by(InventoryFlashActivity.uid))).scalars().all()
            for act in rows:
                if act.status == FlashActivityStatus.ACTIVE and act.ends_at <= now:
                    act.ends_at = now + timedelta(days=7)
            await session.commit()

        async with sessions() as session:
            rows = (await session.execute(select(InventoryFlashActivity).order_by(InventoryFlashActivity.uid))).scalars().all()
            uids = [r_act.uid for r_act in rows if r_act.status == FlashActivityStatus.ACTIVE]

        for uid in uids:
            async with sessions() as session:
                act = await session.get(InventoryFlashActivity, uid)
                lst = await session.get(InventoryListing, act.listing_uid)
                keys = SaleKeys(act.uid, act.generation)
                ltype = await r.type(keys.ledger)
                if ltype == "none":
                    await keys.warm(r, act, lst.seller_uid)
                    warmed.append({"uid": str(uid), "action": "warmed_current_gen", "generation": act.generation, "available": act.available})
                else:
                    mode = await r.hget(keys.ledger, "mode")
                    if mode != "open":
                        actor = AuthenticatedActor(uid=lst.seller_uid, role="admin", is_verified=True, sid="demo", jti="demo", cred_ver=1, iat=0, exp=9999999999, session_exp=9999999999)
                        rebuilt = await maintain(session, r, uid, actor, close=False, generation=act.generation)
                        warmed.append({"uid": str(uid), "action": "rebuilt_next_gen", "generation": rebuilt.generation, "available": rebuilt.available})
                    else:
                        warmed.append({"uid": str(uid), "action": "already_warm", "generation": act.generation, "available": act.available})

        # Verify all 10 activities reconcile with 0 differences
        summary = []
        async with sessions() as session:
            rows = (await session.execute(select(InventoryFlashActivity).order_by(InventoryFlashActivity.uid))).scalars().all()
            for act in rows:
                diffs = await differences(session, act.uid)
                if any(diffs.values()):
                    raise RuntimeError(f"Flash conservation mismatch on {act.uid}: {diffs}")
                transport = {}
                if act.status == FlashActivityStatus.ACTIVE:
                    keys = SaleKeys(act.uid, act.generation)
                    lstock = int(await r.hget(keys.ledger, "stock"))
                    groups = await r.xinfo_groups(keys.stream)
                    grp = next(g for g in groups if g["name"] == GROUP)
                    transport = {
                        "ledger_stock": lstock,
                        "stock_diff": lstock - int(act.available),
                        "pending": int(grp["pending"]),
                        "lag": int(grp.get("lag") or 0),
                    }
                summary.append({
                    "uid": str(act.uid),
                    "status": act.status.value if hasattr(act.status, "value") else str(act.status),
                    "generation": int(act.generation),
                    "quota": int(act.quota),
                    "available": int(act.available),
                    "reserved": int(act.reserved),
                    "sold": int(act.sold),
                    "returned": int(act.returned),
                    "differences": diffs,
                    "transport": transport,
                })
        return {"ok": True, "warmed": warmed, "activities": summary}
    finally:
        await r.aclose()

print(json.dumps(asyncio.run(_run()), ensure_ascii=False))
"""
    raw = subprocess.check_output(
        [*WSL, "docker", "exec", "-i", f"{PROJECT}-inventory-worker-1", "python", "-"],
        input=code,
        text=True,
    ).strip()
    return json.loads(raw.splitlines()[-1])


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action",
        choices=(
            "init",
            "config",
            "up",
            "stop",
            "status",
            "migrate",
            "restore",
            "reconcile",
            "flash-on",
            "flash-off",
            "flash-check",
            "observability-up",
            "observability-stop",
        ),
    )
    args = parser.parse_args()
    repo = wsl_repo_path()

    if args.action == "init":
        info = ensure_demo_env_and_keys(flash_demo_mode=False)
        print(json.dumps(info, ensure_ascii=False))
        return 0

    if args.action == "config":
        ensure_demo_env_and_keys()
        subprocess.run(compose_cmd(repo, "config", "-q", profiles=["observability"]), check=True)
        print("compose.bt3-demo.yml valid")
        return 0

    if args.action == "up":
        if not (ROOT / "frontend" / "dist" / "index.html").exists():
            raise SystemExit("frontend/dist/index.html missing; run `npm --prefix frontend run build` first.")
        info = ensure_demo_env_and_keys(flash_demo_mode=False)
        subprocess.run(compose_cmd(repo, "up", "-d", "--wait", "--remove-orphans"), check=True)
        # If private snapshot already exists, restore volatile redis-cache rankings idempotently
        has_snap = (
            subprocess.run([*WSL, "test", "-f", SNAPSHOT_FILE], check=False).returncode == 0
        )
        if has_snap:
            _run_migration_in_container(from_monolith=False, verify_only=False)
        health = wait_gateway_ready(info["gateway_port"])
        print(json.dumps({"status": "running", "url": f"http://127.0.0.1:{info['gateway_port']}", **health}, ensure_ascii=False))
        return 0

    if args.action == "stop":
        ensure_demo_env_and_keys(flash_demo_mode=False)
        subprocess.run(compose_cmd(repo, "stop", profiles=["observability"]), check=True)
        return 0

    if args.action == "status":
        info = ensure_demo_env_and_keys()
        subprocess.run(compose_cmd(repo, "ps", "-a", profiles=["observability"]), check=True)
        names_out = subprocess.check_output(
            [*WSL, "docker", "ps", "--filter", f"label=com.docker.compose.project={PROJECT}", "--format", "{{.Names}}"],
            text=True,
        )
        names = [n.strip() for n in names_out.splitlines() if n.strip()]
        if names:
            subprocess.run(
                [*WSL, "docker", "stats", "--no-stream", "--format", "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}", *names],
                check=True,
            )
            health = wait_gateway_ready(info["gateway_port"], timeout_sec=10.0)
            reconcile = _run_service_reconciliations()
            print(json.dumps({"url": f"http://127.0.0.1:{info['gateway_port']}", **health, **reconcile}, ensure_ascii=False))
        return 0

    if args.action == "migrate":
        ensure_demo_env_and_keys()
        mig = _run_migration_in_container(from_monolith=True, verify_only=False)
        rec = _run_service_reconciliations()
        out = {**mig, **rec}
        print(json.dumps(out, ensure_ascii=False))
        return 0 if mig.get("ok") and rec["projections_reconcile"]["ok"] and rec["order_saga_reconcile"]["ok"] else 1

    if args.action == "restore":
        ensure_demo_env_and_keys()
        has_snap = subprocess.run([*WSL, "test", "-f", SNAPSHOT_FILE], check=False).returncode == 0
        mig = _run_migration_in_container(from_monolith=not has_snap, verify_only=False)
        rec = _run_service_reconciliations()
        out = {**mig, **rec}
        print(json.dumps(out, ensure_ascii=False))
        return 0 if mig.get("ok") and rec["projections_reconcile"]["ok"] and rec["order_saga_reconcile"]["ok"] else 1

    if args.action == "reconcile":
        ensure_demo_env_and_keys()
        mig = _run_migration_in_container(from_monolith=False, verify_only=True)
        rec = _run_service_reconciliations()
        out = {**mig, **rec}
        print(json.dumps(out, ensure_ascii=False))
        return 0 if mig.get("ok") and rec["projections_reconcile"]["ok"] and rec["order_saga_reconcile"]["ok"] else 1

    if args.action == "flash-on":
        info = ensure_demo_env_and_keys(flash_demo_mode=True)
        subprocess.run(
            compose_cmd(repo, "up", "-d", "--no-deps", "--wait", "inventory-api", "inventory-worker", "order-api", "order-worker"),
            check=True,
        )
        warm = _warm_demo_flash_activities()
        health = wait_gateway_ready(info["gateway_port"])
        if not health["flash_capabilities"].get("test_purchases"):
            raise RuntimeError(f"Expected test_purchases=true after flash-on, got {health['flash_capabilities']}")
        print(json.dumps({"flash_demo_mode": True, **health, "flash_warm": warm}, ensure_ascii=False))
        return 0

    if args.action == "flash-off":
        info = ensure_demo_env_and_keys(flash_demo_mode=False)
        subprocess.run(
            compose_cmd(repo, "up", "-d", "--no-deps", "--wait", "inventory-api", "inventory-worker", "order-api", "order-worker"),
            check=True,
        )
        health = wait_gateway_ready(info["gateway_port"])
        if health["flash_capabilities"].get("test_purchases"):
            raise RuntimeError(f"Expected test_purchases=false after flash-off, got {health['flash_capabilities']}")
        print(json.dumps({"flash_demo_mode": False, **health}, ensure_ascii=False))
        return 0

    if args.action == "flash-check":
        info = ensure_demo_env_and_keys()
        health = wait_gateway_ready(info["gateway_port"], timeout_sec=10.0)
        rec = _run_service_reconciliations()
        out = {"flash_capabilities": health["flash_capabilities"], **rec}
        if health["flash_capabilities"].get("test_purchases"):
            out["flash_activities"] = _warm_demo_flash_activities()["activities"]
        print(json.dumps(out, ensure_ascii=False))
        return 0

    if args.action == "observability-up":
        ensure_demo_env_and_keys()
        subprocess.run(
            compose_cmd(repo, "up", "-d", "--wait", "jaeger", "otel-collector", "prometheus", "grafana", profiles=["observability"]),
            check=True,
        )
        print(
            json.dumps(
                {
                    "observability": "running",
                    "jaeger": "http://127.0.0.1:16687",
                    "prometheus": "http://127.0.0.1:19091",
                    "grafana": "http://127.0.0.1:13001",
                },
                ensure_ascii=False,
            )
        )
        return 0

    if args.action == "observability-stop":
        ensure_demo_env_and_keys()
        subprocess.run(
            compose_cmd(repo, "stop", "grafana", "prometheus", "otel-collector", "jaeger", profiles=["observability"]),
            check=True,
        )
        print(json.dumps({"observability": "stopped"}, ensure_ascii=False))
        return 0

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
