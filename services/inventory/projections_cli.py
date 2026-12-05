"""CLI for overlap-safe projection rebuild and reconciliation against inventory_db."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from bt_common.http_client import InternalHTTPClient, TimeoutProfile

from .config import get_settings
from .projections import rebuild_projections, reconcile_projections


async def _run(action: str, *, reconcile_deletes: bool) -> int:
    s = get_settings()
    engine = create_async_engine(s.DATABASE_URL, hide_parameters=True, pool_size=2, max_overflow=0)
    sessions = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    catalog_client = InternalHTTPClient(
        caller_service="inventory",
        target_service="catalog",
        base_url=s.CATALOG_INTERNAL_BASE_URL,
        internal_secret=lambda: s.INTERNAL_SERVICE_SECRET,
        timeout=TimeoutProfile(connect=0.5, read=3.0, write=0.5, pool=0.5),
    )
    auth_client = InternalHTTPClient(
        caller_service="inventory",
        target_service="auth",
        base_url=s.AUTH_INTERNAL_BASE_URL,
        internal_secret=lambda: s.INTERNAL_SERVICE_SECRET,
        timeout=TimeoutProfile(connect=0.5, read=3.0, write=0.5, pool=0.5),
    )
    try:
        if action == "rebuild":
            result = await rebuild_projections(
                sessions,
                catalog_client=catalog_client,
                auth_client=auth_client,
                reconcile_deletes=reconcile_deletes,
            )
            print(json.dumps(result, ensure_ascii=False))
            return 0
        result = await reconcile_projections(sessions, catalog_client=catalog_client, auth_client=auth_client)
        print(json.dumps(result, ensure_ascii=False))
        return 0 if result["ok"] else 1
    finally:
        await catalog_client.aclose()
        await auth_client.aclose()
        await engine.dispose()


def main() -> int:
    parser = argparse.ArgumentParser(description="BookTrade Inventory read-projection rebuild & reconciliation CLI")
    parser.add_argument("action", choices=["rebuild", "reconcile"])
    parser.add_argument("--no-reconcile-deletes", action="store_true")
    args = parser.parse_args()
    return asyncio.run(_run(args.action, reconcile_deletes=not args.no_reconcile_deletes))


if __name__ == "__main__":
    sys.exit(main())
