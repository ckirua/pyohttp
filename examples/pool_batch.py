"""Fetch several loopback URLs concurrently with :class:`AsyncHTTPPool`."""

from __future__ import annotations

import argparse
import asyncio

from _local_server import local_server


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pool-size", type=int, default=4)
    parser.add_argument(
        "--paths",
        nargs="+",
        default=["/one", "/two", "/three", "/four"],
    )
    return parser.parse_args()


async def _fetch(base_url: str, paths: list[str], pool_size: int) -> None:
    from pyohttp import AsyncHTTPPool

    urls = [f"{base_url}/{path.lstrip('/')}" for path in paths]
    pool = AsyncHTTPPool(pool_size)
    try:
        results = await pool.get_many(urls)
    finally:
        pool.close()

    for url, (status, body) in zip(urls, results, strict=True):
        if status != 200:
            raise RuntimeError(f"{url} returned HTTP {status}")
        print(status, url, body.decode().rstrip())


async def main() -> None:
    args = _arguments()
    if args.pool_size <= 0:
        raise SystemExit("--pool-size must be greater than zero")
    with local_server() as (host, port):
        await _fetch(f"http://{host}:{port}", args.paths, args.pool_size)


if __name__ == "__main__":
    asyncio.run(main())
