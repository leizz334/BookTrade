"""Run reproducible Locust scenarios against a dedicated BookTrade process."""

import argparse
import asyncio
import csv
import json
import os
import socket
import subprocess
import sys
from hashlib import md5
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from uuid import UUID, uuid4

import httpx
from redis.asyncio import Redis
from sqlalchemy import text

from benchmarks.load_contracts import check_inventory, isolated_endpoints
from src.auth.utils import generate_passwd_hash, issue_session_tokens
from src.config import Config
from src.db.main import async_engine
from src.db.models import User


ROOT = Path(__file__).resolve().parents[1]
BOOK_COUNT = 2_000
CONTENDERS = 100
SHORT_TRIALS = [
    ("browse", "BrowseUser", 8, 7),
    ("hot", "HotUser", 8, 7),
    ("bypass", "BypassUser", 8, 7),
    ("login", "LoginUser", 12, 5),
]
LOCUST_LAUNCHER = """
import os, runpy, site, sys
directory = os.environ.get("BOOKTRADE_LOCUST_SITE")
if directory:
    sys.path.insert(0, directory)
    site.addsitedir(directory)
runpy.run_module("locust", run_name="__main__", alter_sys=True)
"""


def trial_output(output, trial):
    with (output / f"{trial}_final.csv").open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    total = next(row for row in rows if row["Name"] == "Aggregated")
    if int(total["Request Count"]) <= 0 or int(total["Failure Count"]):
        raise RuntimeError(f"{trial} recorded no requests or unexpected service failures")
    return {
        "requests": int(total["Request Count"]), "failures": int(total["Failure Count"]),
        "rps": float(total["Requests/s"]), "p50_ms": float(total["50%"]),
        "p95_ms": float(total["95%"]), "p99_ms": float(total["99%"]),
        "outcomes": {row["Name"]: int(row["Request Count"]) for row in rows if row is not total},
    }


async def run_trial(output, data, trial, user_class, users, seconds, contenders=None):
    clean_env = {key: value for key, value in os.environ.items() if not key.startswith("LOCUST_")}
    clean_env["BOOKTRADE_BENCH_DATA"] = json.dumps({**data, "contenders": contenders})
    start = perf_counter()
    with (output / f"{trial}.log").open("wb") as log:
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-s", "-c", LOCUST_LAUNCHER,
            "-f", str(ROOT / "benchmarks" / "locustfile.py"), user_class,
            "--host", data["host"], "--headless", "--only-summary",
            "-u", str(users), "-r", str(users), "-t", f"{seconds}s",
            "--stop-timeout", "5", "--csv", str(output / trial), "--csv-full-history",
            cwd=ROOT, env=clean_env, stdout=log, stderr=log, **hidden_window(),
        )
        try:
            code = await asyncio.wait_for(process.wait(), seconds + 30)
        finally:
            await stop(process)
    if code:
        raise RuntimeError(f"Locust trial {trial} exited with code {code}. See its local log.")
    result = trial_output(output, trial)
    result.update(users=users, limit_seconds=seconds, elapsed_seconds=round(perf_counter() - start, 3))
    print(trial, result, flush=True)
    return result


def hidden_window():
    return {"creationflags": subprocess.CREATE_NO_WINDOW} if sys.platform == "win32" else {}


async def stop(process):
    if process.returncode is None:
        process.terminate()
        try:
            await asyncio.wait_for(process.wait(), 5)
        except asyncio.TimeoutError:
            process.kill()
            await process.wait()


def seed_data(run_id):
    people = [
        {"uid": uuid4(), "username": f"{role}{run_id[:7]}", "email": f"perf-{run_id}-{role}@example.org"}
        for role in ("s", "b", "c", "d", "e", "f")
    ]
    books = [UUID(md5(f"{run_id}-{index}".encode()).hexdigest()) for index in range(1, 33)]
    listings = {name: uuid4() for name in ("browse", "race", "idempotency")}
    return people, books, listings


async def seed(people, books, listings, run_id, password_hash):
    async with async_engine.begin() as connection:
        await connection.execute(text("""
            INSERT INTO users (uid,username,email,first_name,last_name,password_hash,is_verified,role)
            VALUES (:uid,:username,:email,'Perf','Fixture',:hash,true,'user')
        """), [{**person, "hash": password_hash} for person in people])
        await connection.execute(text("""
            INSERT INTO books (uid,user_uid,title,author,publisher,published_date,page_count,language,created_at,update_at)
            SELECT md5(:run || '-' || CAST(n AS text))::uuid, :seller, 'Perf catalog ' || n, 'Perf Author',
                   'Benchmark', DATE '2020-01-01', 110, 'en',
                   clock_timestamp() - n * interval '1 second', clock_timestamp()
            FROM generate_series(1,CAST(:count AS integer)) AS seed(n)
        """), {"run": run_id, "seller": people[0]["uid"], "count": BOOK_COUNT})
        await connection.execute(text("""
            INSERT INTO listings (uid,book_uid,seller_uid,price_cents,stock)
            VALUES (:uid,:book,:seller,1200,:stock)
        """), [
            {"uid": uid, "book": books[index], "seller": people[0]["uid"], "stock": 100 if name == "browse" else 10}
            for index, (name, uid) in enumerate(listings.items())
        ])


async def remove_seed(people):
    async with async_engine.begin() as connection:
        await connection.execute(text("DELETE FROM orders WHERE buyer_uid=:uid"), people[1])
        for table, column in (("listings", "seller_uid"), ("books", "user_uid")):
            await connection.execute(text(f"DELETE FROM {table} WHERE {column}=:uid"), people[0])
        await connection.execute(
            text("DELETE FROM users WHERE uid=ANY(:ids)"), {"ids": [row["uid"] for row in people]}
        )


async def inventory(listing, initial=10):
    async with async_engine.connect() as connection:
        current = (await connection.execute(text(
            "SELECT stock,reserved_stock FROM listings WHERE uid=:listing"
        ), {"listing": listing})).one()
        rows = (await connection.execute(text("""
            SELECT o.uid,o.status,i.quantity FROM orders o JOIN order_items i ON o.uid=i.order_uid
            WHERE i.listing_uid=:listing ORDER BY o.uid
        """), {"listing": listing})).all()
    return check_inventory(initial, *current, [(row.status, row.quantity) for row in rows]), rows


async def stats():
    async with async_engine.connect() as connection:
        result = await connection.exec_driver_sql("""
            SELECT xact_commit,xact_rollback,blks_read,blks_hit,tup_returned,tup_fetched,temp_bytes
            FROM pg_stat_database WHERE datname=current_database()
        """)
        return dict(result.mappings().one())


async def wait_ready(client, process):
    async with asyncio.timeout(15):
        while True:
            if process.returncode is not None:
                raise RuntimeError("Dedicated API exited before becoming ready")
            try:
                response = await client.get("/api/v1/openapi.json")
                if response.status_code == 200 and "/api/v1/orders/" in response.json()["paths"]:
                    return
            except httpx.RequestError:
                pass
            await asyncio.sleep(0.15)


async def measure(client, output, data, listings):
    report = {"trials": {}, "inventory": {}}
    results = report["trials"]
    audit = report["inventory"]
    for endpoint in ("/books/?page_size=20", f"/books/{data['books'][0]}", f"/listings/{data['listings']['browse']}"):
        (await client.get(f"/api/v1{endpoint}")).raise_for_status()
    initial_stats = await stats()

    for name, user_class, users, seconds in SHORT_TRIALS:
        results[name] = await run_trial(output, data, name, user_class, users, seconds)
    login = results["login"]["outcomes"]
    assert login.get("login 200") == 12 and login.get("login 429", 0) > 0, login

    results["race"] = await run_trial(output, data, "race", "PlaceUser", CONTENDERS, 20, CONTENDERS)
    assert results["race"]["outcomes"] == {"place 201": 10, "place 409": 90}, results["race"]
    audit["race"], rows = await inventory(listings["race"])
    assert audit["race"]["available"] == 0 and audit["race"]["reserved"] == 10 and len(rows) == 10
    data = {**data, "cancel_order": str(rows[0].uid)}

    results["duplicate"] = await run_trial(output, data, "duplicate", "DuplicateUser", 24, 15, 24)
    assert results["duplicate"]["outcomes"] == {"duplicate 200": 23, "duplicate 201": 1}
    conflicting = await client.post(
        "/api/v1/orders/", json={"listing_uid": data["listings"]["idempotency"], "quantity": 3},
        headers={"Authorization": data["buyer"], "Idempotency-Key": "load-duplicate"},
    )
    assert conflicting.status_code == 409 and conflicting.json()["error_code"] == "idempotency_conflict"
    audit["idempotency"], duplicates = await inventory(listings["idempotency"])
    assert len(duplicates) == 1 and audit["idempotency"]["reserved"] == 2

    results["cancel"] = await run_trial(output, data, "cancel", "CancelUser", CONTENDERS, 20, CONTENDERS)
    assert results["cancel"]["outcomes"] == {"cancel 200": CONTENDERS}
    audit["after_cancel"], _ = await inventory(listings["race"])
    assert audit["after_cancel"]["available"] == 1 and audit["after_cancel"]["cancelled_orders"] == 1
    report["http_conflicting_replay"] = conflicting.status_code
    _, pending = await inventory(listings["race"])
    for row in [*pending, *duplicates]:
        if row.status == "PENDING_PAYMENT":
            response = await client.post(f"/api/v1/orders/{row.uid}/cancel", headers={"Authorization": data["buyer"]})
            assert response.status_code == 200 and response.json()["status"] == "CANCELLED"
    for name in ("race", "idempotency"):
        audit[f"{name}_after_final_cancels"], _ = await inventory(listings[name])
        assert audit[f"{name}_after_final_cancels"]["available"] == 10
        assert audit[f"{name}_after_final_cancels"]["reserved"] == 0
    report["sql_by_profile"] = (await client.get("/_benchmark/metrics")).raise_for_status().json()
    assert report["sql_by_profile"].get("detail-hot", {}).get("statements", 0) == 0
    assert report["sql_by_profile"]["detail-bypass"]["selects"] == results["bypass"]["requests"] * 3
    await asyncio.sleep(1.1)
    final_stats = await stats()
    report["database_stats_delta"] = {name: final_stats[name] - value for name, value in initial_stats.items()}
    return report


async def main(output):
    isolated_endpoints(Config.DATABASE_URL, Config.REDIS_URL, Config.REDIS_KEY_PREFIX)
    plan = (ROOT / "docs/plans/BOOKTRADE_MASTER_PLAN.md").read_text(encoding="utf-8")
    assert any(line.startswith("| **O-05** |") and line.endswith("| **PASS** |") for line in plan.splitlines())
    async with async_engine.connect() as connection:
        target = (await connection.exec_driver_sql(
            "SELECT current_database(), current_user, version_num FROM alembic_version"
        )).one()
        assert tuple(target) == ("booktrade_test", "booktrade_test", "f410ae010001")
        postgres = (await connection.exec_driver_sql("SHOW server_version")).scalar_one()

    output.mkdir(parents=True, exist_ok=False)
    run_id = uuid4().hex
    password = uuid4().hex
    password_hash = generate_passwd_hash(password)
    people, books, listings = seed_data(run_id)
    prefix = f"{Config.REDIS_KEY_PREFIX}performance:{run_id}:"
    guard = uuid4().hex
    with socket.socket() as endpoint:
        endpoint.bind(("127.0.0.1", 0))
        port = endpoint.getsockname()[1]
    host = f"http://127.0.0.1:{port}"
    env = {
        **os.environ, "REDIS_KEY_PREFIX": prefix, "BOOKTRADE_BENCH_GUARD": guard,
        "AUTH_LOGIN_RATE_LIMIT": '{"ip":12,"account":5,"window_seconds":60}',
    }
    buyer = issue_session_tokens(User(**people[1], password_hash=password_hash, role="user"))["access_token"]
    data = {
        "host": host, "guard": guard, "books": [str(book) for book in books], "password": password,
        "logins": [person["email"] for person in people[2:]],
        "listings": {key: str(value) for key, value in listings.items()}, "buyer": f"Bearer {buyer}",
    }
    seeded = False
    process = None
    try:
        await seed(people, books, listings, run_id, password_hash)
        seeded = True
        with TemporaryDirectory(prefix="booktrade-load-") as scratch:
            with (Path(scratch) / "worker.log").open("wb") as log:
                process = await asyncio.create_subprocess_exec(
                    sys.executable, "-s", "-m", "uvicorn", "benchmarks.load_server:app",
                    "--host", "127.0.0.1", "--port", str(port), "--no-proxy-headers", "--no-access-log",
                    cwd=ROOT, env=env, stdout=log, stderr=log, **hidden_window(),
                )
                try:
                    async with httpx.AsyncClient(base_url=host, headers={"X-Benchmark-Run": guard},
                                                 timeout=10, trust_env=False) as client:
                        await wait_ready(client, process)
                        report = await measure(client, output, data, listings)
                finally:
                    await stop(process)
        report["conditions"] = {
            "postgresql": postgres, "python": sys.version.split()[0], "locust": "2.37.14",
            "cpu_count": os.cpu_count(), "books": BOOK_COUNT, "users": len(people), "listings": len(listings),
            "o05": "PASS", "openapi": 200, "server_workers": 1, "redis_database": 15,
        }
        (output / "audit.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    finally:
        try:
            if seeded:
                await remove_seed(people)
        finally:
            try:
                async with Redis.from_url(Config.REDIS_URL) as redis:
                    keys = [key async for key in redis.scan_iter(match=f"{prefix}*")]
                    if keys:
                        await redis.delete(*keys)
            finally:
                await async_engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    asyncio.run(main(args.output.resolve()))
