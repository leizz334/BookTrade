"""Run the M3 PostgreSQL plans on connection-local synthetic tables only."""

import argparse
import asyncio
import json
from pathlib import Path
from statistics import median

from benchmarks.catalog_sql import SEED
from src.db.main import async_engine

ROWS = 100_000
STATUS = "status IN ('PENDING', 'DELIVERED')"
OUTBOX = """SELECT * FROM outbox_events WHERE {predicate} AND available_at <= statement_timestamp()
ORDER BY available_at, event_id LIMIT 1 FOR UPDATE SKIP LOCKED"""
QUERIES = {
    "catalog_first": "SELECT * FROM books ORDER BY created_at DESC NULLS LAST, uid DESC LIMIT 21",
    "catalog_deep": "SELECT * FROM books ORDER BY created_at DESC NULLS LAST, uid DESC OFFSET 10000 LIMIT 21",
    "buyer_orders": """SELECT o.*, i.* FROM orders o JOIN order_items i ON i.order_uid=o.uid
        WHERE o.buyer_uid=md5('buyer-1')::uuid ORDER BY o.created_at DESC, o.uid DESC LIMIT 21""",
    "expiry": """SELECT o.*, i.* FROM orders o JOIN order_items i ON i.order_uid=o.uid
        WHERE o.status='PENDING_PAYMENT' AND o.expires_at <= statement_timestamp()
        ORDER BY o.expires_at, o.uid LIMIT 1 FOR UPDATE OF o SKIP LOCKED""",
    "flash_lookup": "SELECT * FROM flash_requests WHERE uid=md5('request-90000')::uuid",
    "flash_duplicate_buyer": """SELECT uid FROM orders WHERE flash_activity_uid=md5('sale-1')::uuid
        AND buyer_uid=md5('buyer-1')::uuid""",
    "outbox_generic_bound": "EXECUTE bound('PENDING', 'DELIVERED')",
    "outbox_constant": OUTBOX.format(predicate=STATUS),
}


async def seed(conn):
    for name in ("books", "orders", "order_items", "outbox_events", "flash_requests"):
        await conn.exec_driver_sql(f"CREATE TEMP TABLE {name} (LIKE public.{name} INCLUDING ALL) ON COMMIT DROP")
    from sqlalchemy import text

    await conn.execute(text(SEED), {"lo": 1, "hi": ROWS})
    await conn.exec_driver_sql(f"""
        INSERT INTO orders (uid,buyer_uid,idempotency_key,request_hash,status,created_at,update_at,expires_at,flash_activity_uid)
        SELECT md5('order-'||g)::uuid,md5('buyer-'||(g%100))::uuid,
               CASE WHEN g>100 THEN 'key-'||g END, repeat('a',64),
               CASE WHEN g%500=0 THEN 'PENDING_PAYMENT' ELSE 'PAID' END,
               now()-g*interval '2 minutes', now(), now()+(30-g)*interval '2 minutes',
               CASE WHEN g<=100 THEN md5('sale-1')::uuid END
        FROM generate_series(1,{ROWS}) AS s(g)
    """)
    await conn.exec_driver_sql("""
        INSERT INTO order_items (order_uid,listing_uid,book_uid,seller_uid,book_title,unit_price_cents,quantity,total_cents)
        SELECT uid, uid, uid, uid, 'Synthetic snapshot', 499, 1, 499 FROM orders
    """)
    await conn.exec_driver_sql(f"""
        INSERT INTO outbox_events (event_id,event_type,payload,status,available_at,completed_at)
        SELECT md5('event-'||g)::uuid,'synthetic','{{}}',
               CASE WHEN g%500=0 THEN 'PENDING' ELSE 'COMPLETED' END,
               now()+(1000-g)*interval '1 second', CASE WHEN g%500<>0 THEN now() END
        FROM generate_series(1,{ROWS}) AS s(g)
    """)
    await conn.exec_driver_sql(f"""
        INSERT INTO flash_requests (uid,activity_uid,buyer_uid,generation,request_hash,status,failure_code)
        SELECT md5('request-'||g)::uuid,md5('sale-1')::uuid,md5('buyer-'||g)::uuid,1,repeat('b',64),'FAILED','sold_out'
        FROM generate_series(1,{ROWS}) AS s(g)
    """)
    for name in ("books", "orders", "order_items", "outbox_events", "flash_requests"):
        await conn.exec_driver_sql(f"ANALYZE pg_temp.{name}")


async def measure():
    try:
        async with async_engine.begin() as conn:
            if tuple((await conn.exec_driver_sql("SELECT current_database(), current_user")).one()) != (
                "booktrade_test", "booktrade_test",
            ):
                raise RuntimeError("Use the isolated booktrade_test database and role")
            await seed(conn)
            await conn.exec_driver_sql("SET LOCAL plan_cache_mode=force_generic_plan")
            await conn.exec_driver_sql("PREPARE bound(varchar, varchar) AS " + OUTBOX.format(predicate="status IN ($1,$2)"))
            plans = {}
            for name, sql in QUERIES.items():
                runs = []
                for _ in range(5):
                    raw = (await conn.exec_driver_sql("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql)).scalar_one()
                    runs.append((json.loads(raw) if isinstance(raw, str) else raw)[0])
                plans[name] = {"median_ms": median(p["Execution Time"] for p in runs), "runs": runs}
            lookup = OUTBOX.format(predicate=STATUS)
            before = (await conn.exec_driver_sql(QUERIES["outbox_generic_bound"])).one()
            after = (await conn.exec_driver_sql(lookup)).one()
            assert before == after
            await conn.exec_driver_sql("DEALLOCATE bound")
            return {"postgresql": (await conn.exec_driver_sql("SHOW server_version")).scalar_one(),
                    "rows_per_table": ROWS, "plans": plans}
    finally:
        await async_engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    result = asyncio.run(measure())
    if args.output:
        with args.output.open("x", encoding="utf-8") as file:
            json.dump(result, file, indent=2)
    print(json.dumps({name: plan["median_ms"] for name, plan in result["plans"].items()}))
