"""Manage separate WSL regression containers using the existing .env.test, without logging secrets.

Use the dedicated Windows booktrade Python environment. Does not alter .env.test,
reset databases, touch demo containers, or remove volumes. Start the persistent
demo task first so WSL has an operator-owned application lifecycle.
"""
import argparse
from pathlib import Path
import subprocess

from dotenv import dotenv_values
from sqlalchemy.engine import make_url

ROOT = Path(__file__).resolve().parents[1]
PROJECT = "booktrade-demo-regression"
PRIVATE_ENV = "/home/panda/.booktrade-demo-regression.env"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("start", "stop", "status"))
    args = parser.parse_args()
    settings = dotenv_values(ROOT / ".env.test")
    url = make_url(settings["DATABASE_URL"])
    if (url.host, url.port, url.database, url.username) != ("127.0.0.1", 15432, "booktrade_test", "booktrade_test"):
        raise SystemExit("Expected the original isolated .env.test database endpoint.")
    password = url.password or ""
    if not password or any(c in password for c in "\r\n\x00$"):
        raise SystemExit("Regression password must be a nonempty single-line dotenv-safe value.")
    prefix = ["wsl.exe", "-d", "Ubuntu-24.04", "-u", "root", "--exec"]
    repo = subprocess.check_output([*prefix, "wslpath", "-a", ROOT.as_posix()], text=True).strip()
    if args.action == "start":
        # Secrets cross stdin only, and the exclusive file is never overwritten.
        program = (
            "import os,sys; from pathlib import Path; "
            f"p=Path({PRIVATE_ENV!r}); data=sys.stdin.read(); "
            "old=p.read_text() if p.exists() else None; "
            "assert old is None or old==data, 'Existing regression secret differs; investigate without resetting'; "
            "assert not p.exists() or p.stat().st_mode & 0o077 == 0, 'Private file permissions required'; "
            "fd=os.open(p,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600) if old is None else None; "
            "os.write(fd,data.encode()) if fd is not None else None; "
            "os.close(fd) if fd is not None else None"
        )
        subprocess.run([*prefix, "python3", "-I", "-c", program],
                       input=f"REGRESSION_POSTGRES_PASSWORD='{password}'\n", text=True, check=True)
    command = [*prefix, "docker", "compose", "-p", PROJECT, "--env-file", PRIVATE_ENV,
               "-f", f"{repo}/compose.demo-test.yml"]
    operation = {"start": ["up", "-d", "--wait"], "stop": ["stop"], "status": ["ps", "-a"]}[args.action]
    subprocess.run([*command, *operation], check=True)


if __name__ == "__main__":
    main()
