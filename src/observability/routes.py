from fastapi import APIRouter, Response
from prometheus_client import CONTENT_TYPE_LATEST, Gauge, generate_latest

from src.books.cache import book_detail_cache
from src.config import Config
from src.db.main import async_engine

router = APIRouter(include_in_schema=False)

if Config.METRICS_ENABLED:
    Gauge("booktrade_db_pool_checked_out", "Connections checked out by this API process").set_function(
        async_engine.pool.checkedout,
    )
    Gauge("booktrade_db_pool_capacity", "Max connections per API process").set_function(
        lambda: Config.DB_POOL_SIZE + Config.DB_MAX_OVERFLOW,
    )
    Gauge("booktrade_cache_origin_active", "Active cache origin loads in this API process").set_function(
        lambda: book_detail_cache.active_origin,
    )


@router.get("/metrics")
async def metrics():
    if not Config.METRICS_ENABLED:
        return Response(status_code=404)
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST, "Cache-Control": "no-store"})
