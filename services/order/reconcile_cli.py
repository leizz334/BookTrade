"""CLI for cross-service Order <-> Inventory Saga reconciliation and pending-settlement redrive."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from bt_common.http_client import InternalHTTPClient, TimeoutProfile

from .config import get_settings
from .reconciliation import reconcile_sagas_and_inventory, redrive_stuck_settlements


async def _run(action: str, *, stale_seconds: int, min_age_seconds: int) -> int:
    s = get_settings()
    engine = create_async_engine(s.DATABASE_URL, hide_parameters=True, pool_size=2, max_overflow=0)
    sessions = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    inv_client = InternalHTTPClient(
        caller_service="order",
        target_service="inventory",
        base_url=s.INVENTORY_INTERNAL_BASE_URL,
        internal_secret=lambda: s.INTERNAL_SERVICE_SECRET,
        timeout=TimeoutProfile(connect=0.5, read=3.0, write=0.5, pool=0.5),
    )
    try:
        if action == "redrive":
            res = await redrive_stuck_settlements(sessions, inv_client, min_age_seconds=min_age_seconds)
            print(json.dumps(res, ensure_ascii=False))
            return 0 if res["blocked"] == 0 else 1
        res = await reconcile_sagas_and_inventory(sessions, inv_client, stale_threshold_seconds=stale_seconds)
        print(json.dumps(res, ensure_ascii=False))
        return 0 if res.get("ok") else 1
    finally:
        await inv_client.aclose()
        await engine.dispose()


def main() -> int:
    parser = argparse.ArgumentParser(description="BookTrade Order <-> Inventory Saga reconciliation CLI")
    parser.add_argument("action", choices=["reconcile", "redrive"])
    parser.add_argument("--stale-seconds", type=int, default=1200)
    parser.add_argument("--min-age-seconds", type=int, default=15)
    args = parser.parse_args()
    return asyncio.run(_run(args.action, stale_seconds=args.stale_seconds, min_age_seconds=args.min_age_seconds))


if __name__ == "__main__":
    sys.exit(main())
