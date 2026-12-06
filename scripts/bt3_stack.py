"""Manage the isolated BookTrade BT3 microservices stack in WSL Docker.

- Persists private runtime secrets only under WSL /home/panda/.booktrade-bt3.env (0600).
- Persists Ed25519 JWT keys only under WSL /home/panda/.booktrade-bt3-keys/ (0700 / 0600).
- Never prints secrets, never runs docker system prune or down -v, and never touches
  Adaptive-RAG or original BookTrade demo/regression containers or volumes.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import secrets
import subprocess

ROOT = Path(__file__).resolve().parents[1]
PROJECT = "booktrade-bt3"
PRIVATE_ENV = "/home/panda/.booktrade-bt3.env"
KEYS_DIR = "/home/panda/.booktrade-bt3-keys"
COMPOSE_REL = "deploy/bt3/compose.bt3.yml"
WSL_PREFIX = ["wsl.exe", "-d", "Ubuntu-24.04", "-u", "root", "--exec"]


def wsl_repo_path() -> str:
    return subprocess.check_output([*WSL_PREFIX, "wslpath", "-a", ROOT.as_posix()], text=True).strip()


def _generate_ed25519_keypair() -> tuple[bytes, bytes]:
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

    private_key = Ed25519PrivateKey.generate()
    private_pem = private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    public_pem = private_key.public_key().public_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PublicFormat.SubjectPublicKeyInfo,
    )
    return private_pem, public_pem


def ensure_private_env_and_keys() -> None:
    """Create private env and Ed25519 keypair once; never overwrite existing files."""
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
        "BT3_REDIS_KEY_PREFIX": "booktrade:bt3:",
        "BT3_RABBITMQ_USER": "bt3_mq",
        "BT3_RABBITMQ_PASSWORD": secrets.token_urlsafe(24),
        "BT3_GATEWAY_PORT": "18180",
        "BT3_PROXY_SUBNET": "172.30.83.0/24",
        "BT3_PROXY_DYNAMIC_RANGE": "172.30.83.128/25",
        "BT3_PROXY_ADDRESS": "172.30.83.2",
        "JWT_SECRET": secrets.token_urlsafe(32),
        "EMAIL_TOKEN_SECRET": secrets.token_urlsafe(32),
        "CATALOG_TELEMETRY_SECRET": secrets.token_urlsafe(32),
        "INTERNAL_SERVICE_SECRET": secrets.token_urlsafe(32),
        "SIMULATED_PAYMENT_SECRET": secrets.token_urlsafe(32),
        "BT3_KEYS_DIR": KEYS_DIR,
        "JWT_KEY_ID": "bt3-auth-ed25519-v1",
        "JWT_ACCESS_TOKEN_TTL_SECONDS": "900",
        "BOOK_UV_ENABLED": "false",
        "FLASH_SALE_TEST_MODE": "false",
        "FLASH_SALE_DEMO_MODE": "false",
        "BT3_GRAFANA_ADMIN_USER": "bt3_viewer",
        "BT3_GRAFANA_ADMIN_PASSWORD": secrets.token_urlsafe(24),
    }
    payload = json.dumps(
        {
            "env_path": PRIVATE_ENV,
            "keys_dir": KEYS_DIR,
            "defaults": defaults,
            "private_pem": priv_pem.decode("ascii"),
            "public_pem": pub_pem.decode("ascii"),
        }
    )
    remote = r"""
import json, os, stat, sys
from pathlib import Path

cfg = json.loads(sys.stdin.read())
env_path = Path(cfg["env_path"])
keys_dir = Path(cfg["keys_dir"])
defaults = cfg["defaults"]

if not env_path.exists():
    lines = [f"{k}={v}\n" for k, v in defaults.items()]
    fd = os.open(env_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        os.write(fd, "".join(lines).encode("utf-8"))
    finally:
        os.close(fd)
    status_env = "created"
else:
    mode = env_path.stat().st_mode
    if mode & 0o077:
        os.chmod(env_path, 0o600)
    existing = {}
    raw_lines = env_path.read_text(encoding="utf-8").splitlines()
    for line in raw_lines:
        if "=" in line and not line.lstrip().startswith("#"):
            k, _ = line.split("=", 1)
            existing[k.strip()] = True
    missing = [f"{k}={v}\n" for k, v in defaults.items() if k not in existing]
    if missing:
        with env_path.open("a", encoding="utf-8") as handle:
            handle.writelines(missing)
        status_env = f"appended_{len(missing)}_keys"
    else:
        status_env = "preserved"

keys_dir.mkdir(parents=True, exist_ok=True)
os.chmod(keys_dir, 0o755)
priv_path = keys_dir / "auth_ed25519_private.pem"
pub_path = keys_dir / "auth_ed25519_public.pem"
if not priv_path.exists():
    # Readable by container user uid 10001 via group/owner or explicit bind mount mode.
    fd = os.open(priv_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        os.write(fd, cfg["private_pem"].encode("ascii"))
    finally:
        os.close(fd)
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

print(json.dumps({"env": status_env, "keys": status_keys}))
"""
    subprocess.run([*WSL_PREFIX, "python3", "-I", "-c", remote], input=payload, text=True, check=True)


def compose_cmd(repo: str, *args: str, profiles: list[str] | None = None) -> list[str]:
    profile_args: list[str] = []
    for p in profiles or []:
        profile_args.extend(["--profile", p])
    return [
        *WSL_PREFIX,
        "docker",
        "compose",
        "-p",
        PROJECT,
        "--env-file",
        PRIVATE_ENV,
        "-f",
        f"{repo}/{COMPOSE_REL}",
        *profile_args,
        *args,
    ]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--profile",
        action="append",
        default=[],
        help="Optional Docker Compose profile(s), e.g. --profile observability",
    )
    parser.add_argument(
        "action",
        choices=("init", "config", "build", "up", "stop", "status", "stats", "pg-connections"),
    )
    parser.add_argument("services", nargs="*", help="Optional service names for sequential build/up/stop")
    args = parser.parse_args()
    repo = wsl_repo_path()
    profiles: list[str] = list(args.profile or [])

    if args.action == "init":
        ensure_private_env_and_keys()
        return 0

    ensure_private_env_and_keys()

    if args.action == "config":
        subprocess.run(compose_cmd(repo, "config", "-q", profiles=profiles), check=True)
        print("compose.bt3.yml valid")
        return 0

    if args.action == "build":
        targets = args.services
        if not targets:
            out = subprocess.check_output(compose_cmd(repo, "config", "--services", profiles=profiles), text=True)
            targets = [line.strip() for line in out.splitlines() if line.strip()]
        # Always build sequentially to prevent WSL2 memory contention.
        for svc in targets:
            res = subprocess.run(compose_cmd(repo, "build", svc, profiles=profiles), check=False)
            if res.returncode != 0:
                return res.returncode
        return 0

    if args.action == "up":
        subprocess.run(
            compose_cmd(repo, "up", "-d", "--wait", "--remove-orphans", *args.services, profiles=profiles),
            check=True,
        )
        return 0

    if args.action == "stop":
        subprocess.run(compose_cmd(repo, "stop", *args.services, profiles=profiles), check=True)
        return 0

    if args.action == "status":
        subprocess.run(compose_cmd(repo, "ps", "-a", profiles=profiles), check=True)
        return 0

    if args.action == "stats":
        names_out = subprocess.check_output(
            [*WSL_PREFIX, "docker", "ps", "--filter", f"label=com.docker.compose.project={PROJECT}", "--format", "{{.Names}}"],
            text=True,
        )
        names = [n.strip() for n in names_out.splitlines() if n.strip()]
        if not names:
            print("No running booktrade-bt3 containers")
            return 0
        subprocess.run(
            [
                *WSL_PREFIX,
                "docker",
                "stats",
                "--no-stream",
                "--format",
                "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}",
                *names,
            ],
            check=True,
        )
        return 0

    if args.action == "pg-connections":
        sql = (
            "SELECT coalesce(datname,'<bg>') AS db, coalesce(usename,'<bg>') AS role, "
            "coalesce(state,'<bg>') AS state, count(*) AS conns "
            "FROM pg_stat_activity GROUP BY 1,2,3 ORDER BY 1,2,3;"
        )
        subprocess.run(
            [
                *WSL_PREFIX,
                "docker",
                "exec",
                f"{PROJECT}-postgres-1",
                "sh",
                "-c",
                f'psql -U "$POSTGRES_USER" -d postgres -c "{sql}" && psql -U "$POSTGRES_USER" -d postgres -c "SHOW max_connections;"',
            ],
            check=True,
        )
        return 0

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
