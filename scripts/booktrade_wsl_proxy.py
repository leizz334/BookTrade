"""Expose the existing WSL Docker services on WSL loopback for Windows clients."""

import argparse
import asyncio
from contextlib import suppress
from functools import partial
from ipaddress import IPv4Address


async def copy_stream(reader, writer):
    while data := await reader.read(65536):
        writer.write(data)
        await writer.drain()
    writer.write_eof()


async def forward(reader, writer, *, host, port):
    upstream_writer = None
    try:
        upstream_reader, upstream_writer = await asyncio.wait_for(
            asyncio.open_connection(host, port), timeout=5
        )
        async with asyncio.TaskGroup() as streams:
            streams.create_task(copy_stream(reader, upstream_writer))
            streams.create_task(copy_stream(upstream_reader, writer))
    except* OSError as errors:
        print(f"Connection to {host}:{port} ended: {errors.exceptions[0]}", flush=True)
    finally:
        writer.close()
        if upstream_writer is not None:
            upstream_writer.close()
            with suppress(OSError):
                await upstream_writer.wait_closed()
        with suppress(OSError):
            await writer.wait_closed()


async def serve(postgres_host, redis_host):
    postgres = await asyncio.start_server(
        partial(forward, host=str(postgres_host), port=5432), "127.0.0.1", 15432
    )
    async with postgres:
        redis = await asyncio.start_server(
            partial(forward, host=str(redis_host), port=6379), "127.0.0.1", 16379
        )
        async with redis:
            print("BookTrade proxy listening on 127.0.0.1 ports 15432 and 16379", flush=True)
            await asyncio.gather(postgres.serve_forever(), redis.serve_forever())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("postgres_ip", type=IPv4Address)
    parser.add_argument("redis_ip", type=IPv4Address)
    args = parser.parse_args()
    try:
        asyncio.run(serve(args.postgres_ip, args.redis_ip))
    except KeyboardInterrupt:
        pass
