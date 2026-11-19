"""Compare the actual catalog ordering on a connection-local PostgreSQL data set."""

import argparse
import asyncio
import json
from pathlib import Path
from statistics import median
from time import perf_counter

from sqlalchemy import Text, text
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateIndex
from sqlmodel import select

from src.db.main import async_engine
from src.db.models import Book


ROWS = 100_000
INSERTS = 4_000
REPEATS = 7
SEED = """
INSERT INTO books (uid,title,author,publisher,published_date,page_count,language,created_at,update_at)
SELECT md5('booktrade-catalog-' || g)::uuid,
       'Catalog title ' || g || repeat(' x', g%60), 'Author ' || g%1300, 'Publisher ' || g%90,
       date '2000-01-01' + (g%8000), 100+g%900, (ARRAY['en','zh','es','fr'])[1+g%4],
       CASE WHEN g%101<>0 THEN timestamp '2026-01-01' - (g/4)*interval '1 minute' END,
       timestamp '2026-01-01'
FROM generate_series(CAST(:lo AS integer), CAST(:hi AS integer)) AS series(g)
"""


def catalog_sql(offset):
    statement = (
        select(Book).order_by(Book.created_at.desc().nulls_last(), Book.uid.desc()).offset(offset).limit(21)
    )
    return str(statement.compile(dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}))


async def catalog_plans(connection):
    result = {}
    rows = {}
    for name, offset in (("first_page", 0), ("deep_page", 10_000)):
        query = catalog_sql(offset)
        rows[name] = (await connection.exec_driver_sql(query)).all()
        explain = text("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + query).columns(plan=Text)
        plans = []
        for _ in range(REPEATS):
            value = (await connection.execute(explain)).scalar_one()
            plans.append((json.loads(value) if isinstance(value, str) else value)[0])
        result[name] = {
            "query": query, "runs": plans,
            "median_ms": median(plan["Execution Time"] for plan in plans),
        }
    return result, rows


async def insert_cost(connection):
    timings = []
    for batch in range(5):
        offset = ROWS + batch * INSERTS
        savepoint = await connection.begin_nested()
        start = perf_counter()
        await connection.execute(text(SEED), {"lo": offset + 1, "hi": offset + INSERTS})
        timings.append(round((perf_counter() - start) * 1000, 3))
        await savepoint.rollback()
    return {"rows_per_batch": INSERTS, "sample_ms": timings, "median_ms": median(timings)}


async def measure(before_only):
    try:
        async with async_engine.begin() as connection:
            identity = (await connection.exec_driver_sql("SELECT current_database(), current_user")).one()
            if tuple(identity) != ("booktrade_test", "booktrade_test"):
                raise RuntimeError("Catalog benchmark requires the isolated booktrade_test database and role")
            result = {
                "postgresql": (await connection.exec_driver_sql("SHOW server_version")).scalar_one(),
                "rows": ROWS, "repeats": REPEATS, "storage": "temporary table, warm connection",
            }
            await connection.exec_driver_sql(
                "CREATE TEMP TABLE books (LIKE public.books INCLUDING DEFAULTS, PRIMARY KEY(uid)) ON COMMIT DROP"
            )
            await connection.execute(text(SEED), {"lo": 1, "hi": ROWS})
            await connection.exec_driver_sql("ANALYZE pg_temp.books")
            result["before"], before = await catalog_plans(connection)
            if before_only:
                return result

            index = next(index for index in Book.__table__.indexes if index.name == "ix_books_catalog_order")
            ddl = str(CreateIndex(index).compile(dialect=postgresql.dialect()))
            start = perf_counter()
            await connection.exec_driver_sql(ddl)
            result["index_build_ms"] = round((perf_counter() - start) * 1000, 3)
            result["index_bytes"] = (await connection.exec_driver_sql(
                "SELECT pg_relation_size('pg_temp.ix_books_catalog_order')"
            )).scalar_one()
            result["after"], after = await catalog_plans(connection)
            assert before == after, "The index must preserve catalog ordering and payloads"
            result["identical_rows"] = True
            result["index_insert_cost"] = await insert_cost(connection)
            await connection.exec_driver_sql("DROP INDEX pg_temp.ix_books_catalog_order")
            result["baseline_insert_cost"] = await insert_cost(connection)
            return result
    finally:
        await async_engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--before-only", action="store_true")
    parser.add_argument("--output", type=Path)
    options = parser.parse_args()
    report = asyncio.run(measure(options.before_only))
    if options.output:
        options.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    for variant in ("before", "after"):
        if variant in report:
            print(variant, {scenario: data["median_ms"] for scenario, data in report[variant].items()})
    if not options.before_only:
        print("index bytes", report["index_bytes"], "index build ms", report["index_build_ms"])
        print("insert median ms", report["baseline_insert_cost"]["median_ms"], report["index_insert_cost"]["median_ms"])
