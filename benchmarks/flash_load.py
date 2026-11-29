"""Bounded flash-sale traffic driver for M1 acceptance and the later performance matrix."""

import argparse
import asyncio
from collections import Counter
from pathlib import Path
from uuid import UUID

import httpx

from .load_contracts import verify_host


async def burst(client, activity, generation, tokens, *, concurrency=24, pg=False):
    """Use one eligible buyer per token; never conflate 202 with committed PG orders."""
    route = f"/api/v1/flash-sales/{activity}/purchase" + ("/pg" if pg else "")
    remaining = iter(enumerate(tokens))
    responses = []

    async def worker():
        for index, token in remaining:
            response = await client.post(route, json={}, headers={
                "Authorization": f"Bearer {token}", "Idempotency-Key": f"burst-{index}",
                "X-Flash-Generation": str(generation),
            })
            payload = response.json()
            responses.append((response.status_code, payload))

    await asyncio.gather(*(worker() for _ in range(concurrency)))
    return responses


async def main(args):
    from src.flash_sales.runtime import isolated_mode

    if not isolated_mode():
        raise SystemExit("Use the isolated flash-sale test configuration")
    verify_host(args.host)
    tokens = args.tokens.read_text(encoding="utf-8").splitlines()
    if not tokens or not all(tokens) or len(set(tokens)) != len(tokens):
        raise SystemExit("Provide one unique synthetic access token per buyer")
    async with httpx.AsyncClient(base_url=args.host, trust_env=False, timeout=15) as client:
        results = await burst(client, args.activity, args.generation, tokens, concurrency=args.concurrency, pg=args.pg)
    print(dict(sorted(Counter(code for code, _ in results).items())))
    print("HTTP outcomes only: reconcile committed orders separately.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", required=True)
    parser.add_argument("--activity", required=True, type=UUID)
    parser.add_argument("--generation", required=True, type=int)
    parser.add_argument("--tokens", required=True, type=Path, help="Local file of ephemeral synthetic access tokens")
    parser.add_argument("--concurrency", type=int, default=24, choices=range(1, 129), metavar="1..128")
    parser.add_argument("--pg", action="store_true")
    asyncio.run(main(parser.parse_args()))
