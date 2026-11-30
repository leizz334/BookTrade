"""Provision the isolated demo DB on the retained M5 volume, without resetting data.

Run explicitly as WSL root after starting the existing PostgreSQL container. The
private env is persisted *before* SQL, so an interrupted run can resume without
losing a newly generated password. Existing roles/passwords are never altered.
"""
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
from urllib.parse import quote, unquote, urlsplit

PROJECT = "booktrade-m5-verify"
DB_CONTAINER = f"{PROJECT}-db-1"
OUTPUT = Path("/home/panda/.booktrade-demo.env")
BASE_ENV = Path("/home/panda/.booktrade-m5-verify.env")


def read_env(path):
    return dict(line.split("=", 1) for line in path.read_text(encoding="utf-8").splitlines()
                if line and not line.startswith("#") and "=" in line)


def main():
    if os.name != "posix" or os.geteuid() != 0:
        raise SystemExit("Run explicitly as WSL root; this script never changes Docker permissions.")
    if not BASE_ENV.is_file():
        raise SystemExit("Retained M5 private environment is required; nothing changed.")
    containers = json.loads(subprocess.check_output(["docker", "inspect", DB_CONTAINER], text=True))
    db = containers[0]
    if db["Config"]["Labels"].get("com.docker.compose.project") != PROJECT or not db["State"]["Running"]:
        raise SystemExit("Expected retained, running M5 PostgreSQL container.")
    expected_volume = PROJECT + "_postgres-v16"
    if not any(m.get("Name") == expected_volume for m in db["Mounts"]):
        raise SystemExit("Refusing a database on an unexpected volume.")
    original = dict(x.split("=", 1) for x in db["Config"]["Env"] if "=" in x)

    def sql(statement):
        # Send SQL on stdin, not a process command line containing credentials.
        return subprocess.check_output(
            ["docker", "exec", "-i", DB_CONTAINER, "psql", "-X", "-v", "ON_ERROR_STOP=1",
             "-U", original["POSTGRES_USER"], "-d", original["POSTGRES_DB"], "-At"],
            input=statement, text=True,
        ).strip()

    role_exists = sql("SELECT EXISTS(SELECT 1 FROM pg_roles WHERE rolname='booktrade_demo');") == "t"
    db_exists = sql("SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname='booktrade_demo');") == "t"
    if not OUTPUT.exists():
        if role_exists or db_exists:
            raise SystemExit("Demo role/database exists without its private env; investigate, do not reset it.")
        password = secrets.token_urlsafe(32)
        values = read_env(BASE_ENV)
        values.update({
            "DATABASE_URL": f"postgresql+asyncpg://booktrade_demo:{quote(password, safe='')}@db:5432/booktrade_demo",
            "REDIS_KEY_PREFIX": "booktrade:demo:", "CRITICAL_REDIS_DB": "0",
            "FLASH_SALE_TEST_MODE": "false", "METRICS_ENABLED": "false",
            "BOOKTRADE_DEMO_PASSWORD": secrets.token_urlsafe(20),
            "DB_POOL_SIZE": "3", "DB_MAX_OVERFLOW": "1",
            "PUBLIC_BASE_URL": "http://127.0.0.1:5181", "DEMO_FRONTEND_PORT": "5181",
            # No demo message may reach a real SMTP server.
            "MAIL_SERVER": "127.0.0.1", "MAIL_PORT": "1025", "USE_CREDENTIALS": "false",
            "MAIL_STARTTLS": "false", "MAIL_SSL_TLS": "false",
        })
        fd = os.open(OUTPUT, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write("".join(f"{k}={v}\n" for k, v in values.items()))
            stream.flush()
            os.fsync(stream.fileno())
    else:
        if OUTPUT.stat().st_mode & 0o077:
            raise SystemExit("Existing private env must have mode 0600; nothing changed.")
        values = read_env(OUTPUT)
        address = urlsplit(values.get("DATABASE_URL", ""))
        if (address.scheme, address.hostname, address.port, address.path, address.username) != (
            "postgresql+asyncpg", "db", 5432, "/booktrade_demo", "booktrade_demo"
        ) or address.query or address.fragment or values.get("REDIS_KEY_PREFIX") != "booktrade:demo:":
            raise SystemExit("Existing private env has an unexpected database or Redis namespace.")
        if values.get("FLASH_SALE_TEST_MODE") != "false":
            raise SystemExit("Production flash writes must remain disabled.")
        password = unquote(address.password or "")
    if not re.fullmatch(r"[A-Za-z0-9_-]{32,128}", password):
        raise SystemExit("Expected a generated URL-safe demo database password.")
    if not role_exists:
        sql(f"CREATE ROLE booktrade_demo LOGIN PASSWORD '{password}' NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION;")
    flags = sql("SELECT (rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls) "
                "FROM pg_roles WHERE rolname='booktrade_demo';")
    if flags != "f":
        raise SystemExit("Existing demo role has unexpected privileges; refusing to change it.")
    if not db_exists:
        sql("CREATE DATABASE booktrade_demo OWNER booktrade_demo;")
    if sql("SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname='booktrade_demo';") != "booktrade_demo":
        raise SystemExit("Existing demo database has an unexpected owner; nothing reset.")
    sql("REVOKE ALL ON DATABASE booktrade_demo FROM PUBLIC;")
    print(f"Dedicated non-superuser booktrade_demo ready on retained {expected_volume}.")
    print(f"Private env reused/persisted at {OUTPUT}; existing passwords and original databases unchanged.")


if __name__ == "__main__":
    main()
