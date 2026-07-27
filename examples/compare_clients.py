"""Compare complete-body HTTP requests on the same local workload.

Build/install pyohttp first from ``../pyohttp``::

    python -m pip install maturin
    maturin develop --release

The optional comparisons can be installed with::

    python -m pip install aiohttp httpx

Both optional packages are detected at runtime and reported as ``unsupported``
when absent.  A deterministic HTTP/1.1 server binds to 127.0.0.1 by default;
no external network service is contacted.

This harness intentionally compares the stable complete-body tuple API
(``get``/``get_many``).  The richer ``Request``/``Response`` and streaming
lifecycle examples live in ``basic_usage.py``; this script does not claim to
exercise HTTPS/TLS, redirects, or proxy transports.
"""

from __future__ import annotations

import argparse
import asyncio
import importlib
import json
from typing import Any, Awaitable, Callable, Dict, Iterable, List, Optional, Tuple

from _local_server import local_server

Result = Tuple[int, bytes]


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Compare local pyohttp, aiohttp, and httpx requests.",
        epilog=(
            "Build pyohttp with: python -m pip install maturin && "
            "maturin develop --release; optional comparisons: "
            "python -m pip install aiohttp httpx"
        ),
    )
    parser.add_argument(
        "--backend",
        choices=("all", "pyohttp", "aiohttp", "httpx"),
        default="all",
        help="backend to run (default: all available backends)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=0,
        help="local server port (0 chooses a free port; default: 0)",
    )
    parser.add_argument(
        "--paths",
        nargs="+",
        default=["/one", "/two", "/three"],
        help="request paths, retained in result order (default: /one /two /three)",
    )
    return parser.parse_args()


def _normal_path(path: str) -> str:
    return f"/{path.lstrip('/')}"


def _url(base_url: str, path: str) -> str:
    return f"{base_url}{_normal_path(path)}"


def _validate(paths: List[str], responses: List[Result]) -> List[dict[str, object]]:
    if len(responses) != len(paths):
        raise RuntimeError(f"expected {len(paths)} responses, received {len(responses)}")
    ordered: List[dict[str, object]] = []
    for path, (status, body) in zip(paths, responses):
        expected = f"local response {path}\n".encode("utf-8")
        if status != 200 or body != expected:
            raise RuntimeError(
                f"unexpected response for {path!r}: status={status}, body={body!r}"
            )
        ordered.append(
            {"path": path, "status": status, "body": body.decode("utf-8")}
        )
    return ordered


def _missing(module: str) -> Optional[dict[str, object]]:
    try:
        importlib.import_module(module)
    except ImportError as error:
        return {
            "status": "unsupported",
            "error": f"optional dependency {module!r} is not installed: {error}",
        }
    return None


async def _pyohttp(urls: List[str]) -> List[Result]:
    from pyohttp import AsyncHTTPPool

    pool = AsyncHTTPPool(min(4, max(1, len(urls))))
    try:
        return await pool.get_many(urls)
    finally:
        pool.close()


async def _aiohttp(urls: List[str]) -> List[Result]:
    aiohttp = importlib.import_module("aiohttp")

    async def fetch(session: Any, url: str) -> Result:
        async with session.get(url) as response:
            return response.status, await response.read()

    async with aiohttp.ClientSession() as session:
        return list(await asyncio.gather(*(fetch(session, url) for url in urls)))


async def _httpx(urls: List[str]) -> List[Result]:
    httpx = importlib.import_module("httpx")

    async def fetch(client: Any, url: str) -> Result:
        response = await client.get(url)
        return response.status_code, response.content

    async with httpx.AsyncClient(trust_env=False) as client:
        return list(await asyncio.gather(*(fetch(client, url) for url in urls)))


async def _run_backend(
    name: str,
    paths: List[str],
    urls: List[str],
    fetch: Callable[[List[str]], Awaitable[List[Result]]],
) -> Dict[str, object]:
    module = {"aiohttp": "aiohttp", "httpx": "httpx"}.get(name)
    if module is not None:
        missing = _missing(module)
        if missing is not None:
            return {"backend": name, **missing}
    try:
        responses = await fetch(urls)
        return {
            "backend": name,
            "status": "ok",
            "requests": len(urls),
            "ordered_results": _validate(paths, responses),
        }
    except Exception as error:
        return {
            "backend": name,
            "status": "error",
            "requests": len(urls),
            "error": f"{type(error).__name__}: {error}",
        }


async def _run(paths: Iterable[str], backend: str, port: int) -> None:
    path_list = [_normal_path(path) for path in paths]
    selected = {
        "pyohttp": _pyohttp,
        "aiohttp": _aiohttp,
        "httpx": _httpx,
    }
    names = list(selected) if backend == "all" else [backend]
    with local_server(port) as (host, bound_port):
        base_url = f"http://{host}:{bound_port}"
        urls = [_url(base_url, path) for path in path_list]
        results = [
            await _run_backend(name, path_list, urls, selected[name]) for name in names
        ]
        print(json.dumps({"server": base_url, "results": results}))


def main() -> int:
    args = _arguments()
    if args.port < 0 or args.port > 65535:
        raise SystemExit("--port must be between 0 and 65535")
    try:
        asyncio.run(_run(args.paths, args.backend, args.port))
    except Exception as error:
        print(json.dumps({"status": "error", "error": f"{type(error).__name__}: {error}"}))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
