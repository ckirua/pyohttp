"""Run the smallest complete pyohttp example against a local HTTP server.

Build/install pyohttp first from ``../pyohttp``::

    python -m pip install maturin
    maturin develop --release

This script uses only the Python standard library besides the installed
``pyohttp`` extension.  It starts a deterministic HTTP/1.1 server on
127.0.0.1, so it makes no network calls by default.
"""

from __future__ import annotations

import argparse
import asyncio
import json
from typing import TYPE_CHECKING, Iterable

from _local_server import local_server

if TYPE_CHECKING:
    from pyohttp import AsyncHTTPClient


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Demonstrate tuple, rich Request/Response, and streaming APIs "
            "against a local server."
        ),
        epilog=(
            "Install pyohttp first: python -m pip install maturin && "
            "maturin develop --release"
        ),
    )
    parser.add_argument(
        "--port",
        type=int,
        default=0,
        help="local server port (0 chooses a free port; default: 0)",
    )
    parser.add_argument(
        "--pool-size",
        type=int,
        default=2,
        help="AsyncHTTPPool idle connection limit (default: 2)",
    )
    parser.add_argument(
        "--paths",
        nargs="+",
        default=["/one", "/two", "/three"],
        help="request paths, retained in the order printed (default: /one /two /three)",
    )
    return parser.parse_args()


def _normal_path(path: str) -> str:
    return f"/{path.lstrip('/')}"


def _url(base_url: str, path: str) -> str:
    return f"{base_url}{_normal_path(path)}"


def _checked_result(path: str, result: tuple[int, bytes]) -> dict[str, object]:
    path = _normal_path(path)
    status, body = result
    expected = f"local response {path}\n".encode("utf-8")
    if status != 200 or body != expected:
        raise RuntimeError(
            f"unexpected response for {path!r}: status={status}, body={body!r}"
        )
    return {"path": path, "status": status, "body": body.decode("utf-8")}

async def _rich_request_and_stream(client: AsyncHTTPClient, base_url: str) -> None:
    """Exercise rich request and streaming APIs without contacting a remote host."""

    from pyohttp import Request

    rich_path = "/rich?example=request"
    request = Request(
        method="GET",
        url=f"{base_url}/rich",
        headers=(("X-Example", "first"), ("X-Example", "second")),
        params={"example": "request"},
        timeout=5.0,
        follow_redirects=False,
    )
    response = await client.request(request)
    expected = f"local response {rich_path}\n".encode()
    if (
        response.status != 200
        or response.body != expected
        or response.url != f"{base_url}{rich_path}"
        or response.http_version != "HTTP/1.1"
    ):
        raise RuntimeError(
            "unexpected rich response: "
            f"status={response.status}, body={response.body!r}, "
            f"url={response.url!r}, http_version={response.http_version!r}"
        )
    print(
        json.dumps(
            {
                "operation": "request",
                "request_headers": request.header_items,
                "status": response.status,
                "headers": response.headers,
                "raw_headers": [
                    (name.decode("ascii"), value.decode("latin-1"))
                    for name, value in response.raw_headers
                ],
                "url": response.url,
                "http_version": response.http_version,
                "body": response.body.decode(),
            }
        )
    )

    stream = await client.stream_request(
        Request("GET", f"{base_url}/stream", follow_redirects=False)
    )
    chunks: list[bytes] = []
    try:
        async for chunk in stream:
            chunks.append(chunk)
        stream_body = b"".join(chunks)
        expected = b"local response /stream\n"
        if (
            stream.status != 200
            or stream_body != expected
            or stream.url != f"{base_url}/stream"
            or stream.http_version != "HTTP/1.1"
        ):
            raise RuntimeError(
                "unexpected stream response: "
                f"status={stream.status}, body={stream_body!r}, "
                f"url={stream.url!r}, http_version={stream.http_version!r}"
            )
        print(
            json.dumps(
                {
                    "operation": "stream_request",
                    "status": stream.status,
                    "headers": stream.headers,
                    "raw_headers": [
                        (name.decode("ascii"), value.decode("latin-1"))
                        for name, value in stream.raw_headers
                    ],
                    "url": stream.url,
                    "http_version": stream.http_version,
                    "chunks": len(chunks),
                    "body": stream_body.decode(),
                }
            )
        )
    finally:
        await stream.aclose()


async def _run(paths: Iterable[str], pool_size: int, port: int) -> None:
    # Import after argument parsing so --help works before maturin installation.
    from pyohttp import AsyncHTTPClient, AsyncHTTPPool, get

    path_list = [_normal_path(path) for path in paths]
    with local_server(port) as (host, bound_port):
        base_url = f"http://{host}:{bound_port}"
        single_path = "/single"
        single = await get(_url(base_url, single_path))
        print(json.dumps({"operation": "get", **_checked_result(single_path, single)}))

        client_path = "/client"
        client = AsyncHTTPClient()
        print(
            json.dumps({"operation": "client_open", "closed": client.closed})
        )
        try:
            client_result = await client.get(_url(base_url, client_path))
            client_checked = _checked_result(client_path, client_result)
            print(json.dumps({"operation": "client_get", **client_checked}))
            await _rich_request_and_stream(client, base_url)
        finally:
            client.close()
        print(json.dumps({"operation": "client_closed", "closed": client.closed}))


        pool = AsyncHTTPPool(pool_size)
        print(json.dumps({"operation": "pool_open", "size": pool.size, "closed": pool.closed}))
        try:
            results = await pool.get_many([_url(base_url, path) for path in path_list])
            checked = [
                _checked_result(path, result) for path, result in zip(path_list, results)
            ]
            print(json.dumps({"operation": "get_many", "ordered_results": checked}))
        finally:
            pool.close()
        print(json.dumps({"operation": "pool_closed", "closed": pool.closed}))


def main() -> int:
    args = _arguments()
    if args.pool_size < 1:
        raise SystemExit("--pool-size must be greater than zero")
    if args.port < 0 or args.port > 65535:
        raise SystemExit("--port must be between 0 and 65535")
    try:
        asyncio.run(_run(args.paths, args.pool_size, args.port))
    except Exception as error:
        print(json.dumps({"error": str(error)}))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
