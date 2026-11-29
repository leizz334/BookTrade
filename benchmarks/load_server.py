"""Loopback-only ASGI instrumentation, launched exclusively by the benchmark runner."""

from collections import defaultdict
from contextvars import ContextVar
from os import environ
from time import perf_counter

from fastapi import Request, Response
from redis.exceptions import RedisError
from sqlalchemy import event

from benchmarks.load_contracts import EXPECTED, isolated_endpoints
from src import app
from src.books.cache import book_detail_cache
from src.config import Config
from src.db.main import async_engine


guard = environ["BOOKTRADE_BENCH_GUARD"]
base_prefix, separator, run_id = Config.REDIS_KEY_PREFIX.partition("performance:")
if not run_id or not separator:
    raise RuntimeError("Dedicated benchmark namespace is required")
isolated_endpoints(Config.DATABASE_URL, Config.REDIS_URL, base_prefix)

profile = ContextVar("performance_profile", default="")
metrics = defaultdict(lambda: {"statements": 0, "selects": 0, "sql_ms": 0.0, "peak_checked_out": 0})
original_cache = book_detail_cache.get_or_load


async def selected_cache(book_uid, load):
    if profile.get() == "detail-bypass":
        return await load()
    if profile.get() in {"detail-no-lock", "detail-fault-unbound"}:
        try:
            hit, cached = await book_detail_cache.lookup(book_uid)
        except (RedisError, TimeoutError):
            hit, cached = False, None
        if hit:
            return cached
        if profile.get() == "detail-fault-unbound":
            return await load()
        detail = await book_detail_cache.load_origin(load)
        if detail is not None:
            await book_detail_cache.redis.set(book_detail_cache.key(book_uid), detail.model_dump_json(), ex=120)
        return detail
    if profile.get() == "detail-cold":
        await book_detail_cache.invalidate(book_uid)
    return await original_cache(book_uid, load)


book_detail_cache.get_or_load = selected_cache


@app.middleware("http")
async def measure(request: Request, call_next):
    if request.headers.get("X-Benchmark-Run") != guard:
        return Response(status_code=404)
    selected = request.headers.get("X-Benchmark-Profile", "")
    if selected and selected not in EXPECTED:
        return Response(status_code=400)
    reset = profile.set(selected)
    try:
        return await call_next(request)
    finally:
        profile.reset(reset)


@app.get("/_benchmark/metrics", include_in_schema=False)
async def load_metrics():
    return metrics


@event.listens_for(async_engine.sync_engine, "before_cursor_execute")
def before_sql(connection, cursor, statement, parameters, context, executemany):
    row = metrics[profile.get()]
    row["statements"] += 1
    row["selects"] += statement.lstrip().upper().startswith("SELECT")
    row["peak_checked_out"] = max(row["peak_checked_out"], async_engine.pool.checkedout())
    context.benchmark_sql_start = perf_counter()


@event.listens_for(async_engine.sync_engine, "after_cursor_execute")
def after_sql(connection, cursor, statement, parameters, context, executemany):
    metrics[profile.get()]["sql_ms"] += (perf_counter() - context.benchmark_sql_start) * 1000
