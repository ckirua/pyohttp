"""Focused loopback benchmark for the lean ``get`` request paths.

The benchmark intentionally keeps both workloads small and explicit:
``AsyncHTTPClient.get`` is called one request at a time, while
``AsyncHTTPPool.get_many`` is called with bounded batches.  No external service
or rich request API is involved, so the JSON output can be compared before and
after changes to the bridge methods.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import time
from typing import Any, Iterable, Sequence


class LocalHTTPServer:
    """Deterministic HTTP/1.1 loopback fixture used by both workloads."""

    def __init__(self, body: bytes, delay: float) -> None:
        self.body = body
        self.delay = delay
        self.host = "127.0.0.1"
        self.port = 0
        self._server: asyncio.AbstractServer | None = None
        self._handler_tasks: set[asyncio.Task[Any]] = set()
        self._writers: set[asyncio.StreamWriter] = set()
        self._connections = 0
        self._requests = 0
        self._responses = 0
        self._active_requests = 0
        self._max_active_requests = 0
        self._errors = 0

    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self._accept,
            self.host,
            0,
            limit=64 * 1024,
        )
        sockets = self._server.sockets or ()
        if not sockets:
            raise RuntimeError("local benchmark server did not bind a socket")
        self.port = int(sockets[0].getsockname()[1])

    async def close(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
        await self.quiesce()

    async def quiesce(self) -> None:
        """Close accepted streams and wait for all fixture handlers."""
        current = asyncio.current_task()
        while self._writers or any(task is not current for task in self._handler_tasks):
            writers = tuple(self._writers)
            for writer in writers:
                writer.close()
            if writers:
                await asyncio.gather(
                    *(writer.wait_closed() for writer in writers),
                    return_exceptions=True,
                )
            tasks = tuple(
                task for task in self._handler_tasks if task is not current
            )
            for task in tasks:
                if not task.done():
                    task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            await asyncio.sleep(0)

    @property
    def url(self) -> str:
        if not self.port:
            raise RuntimeError("local benchmark server is not running")
        return f"http://{self.host}:{self.port}/payload"

    def reset_measurements(self) -> None:
        if self._writers or self._handler_tasks or self._active_requests:
            raise RuntimeError("cannot reset fixture while handlers are active")
        self._connections = 0
        self._requests = 0
        self._responses = 0
        self._active_requests = 0
        self._max_active_requests = 0
        self._errors = 0

    def measurements(self) -> dict[str, int]:
        return {
            "connections": self._connections,
            "requests": self._requests,
            "responses": self._responses,
            "max_active_requests": self._max_active_requests,
            "errors": self._errors,
        }

    def _accept(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        task = asyncio.create_task(self._handle(reader, writer))
        self._handler_tasks.add(task)
        self._writers.add(writer)

        def finished(completed: asyncio.Task[Any]) -> None:
            self._handler_tasks.discard(completed)
            self._writers.discard(writer)

        task.add_done_callback(finished)

    async def _handle(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        task = asyncio.current_task()
        self._connections += 1
        try:
            while True:
                try:
                    block = await asyncio.wait_for(
                        reader.readuntil(b"\r\n\r\n"), timeout=30.0
                    )
                except (asyncio.IncompleteReadError, asyncio.LimitOverrunError):
                    break
                except asyncio.TimeoutError:
                    self._errors += 1
                    break

                request_line, *header_lines = block[:-4].split(b"\r\n")
                parts = request_line.split()
                if len(parts) != 3 or parts[0] != b"GET" or parts[2] != b"HTTP/1.1":
                    self._errors += 1
                    await self._write_response(writer, 400, b"")
                    break

                self._requests += 1
                self._active_requests += 1
                self._max_active_requests = max(
                    self._max_active_requests, self._active_requests
                )
                try:
                    if self.delay:
                        await asyncio.sleep(self.delay)
                    await self._write_response(writer, 200, self.body)
                finally:
                    self._active_requests -= 1

                close_requested = any(
                    line.lower() == b"connection: close" for line in header_lines
                )
                if close_requested:
                    break
        except asyncio.CancelledError:
            raise
        except (ConnectionError, OSError):
            self._errors += 1
        except Exception:
            self._errors += 1
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except (ConnectionError, asyncio.CancelledError):
                pass
            finally:
                if task is not None:
                    self._handler_tasks.discard(task)
                self._writers.discard(writer)

    async def _write_response(
        self,
        writer: asyncio.StreamWriter,
        status: int,
        body: bytes,
    ) -> None:
        reason = b"OK" if status == 200 else b"Bad Request"
        writer.write(
            b"HTTP/1.1 "
            + str(status).encode("ascii")
            + b" "
            + reason
            + b"\r\nContent-Type: application/octet-stream\r\nContent-Length: "
            + str(len(body)).encode("ascii")
            + b"\r\nConnection: keep-alive\r\n\r\n"
            + body
        )
        await writer.drain()
        self._responses += 1


def _make_body(size: int) -> bytes:
    pattern = b"pyohttp-lean-get-body-0123456789\n"
    if size == 0:
        return b""
    return (pattern * ((size + len(pattern) - 1) // len(pattern)))[:size]


def _percentile(values: Sequence[float], fraction: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    position = (len(ordered) - 1) * fraction
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower)


def _latency_summary(values: Sequence[float]) -> dict[str, float | None]:
    return {
        "p50": _percentile(values, 0.50),
        "p95": _percentile(values, 0.95),
        "p99": _percentile(values, 0.99),
    }


def _positive_int(value: str) -> int:
    number = int(value)
    if number <= 0:
        raise argparse.ArgumentTypeError("must be greater than zero")
    return number


def _nonnegative_int(value: str) -> int:
    number = int(value)
    if number < 0:
        raise argparse.ArgumentTypeError("must not be negative")
    return number


def _nonnegative_float(value: str) -> float:
    number = float(value)
    if number < 0:
        raise argparse.ArgumentTypeError("must not be negative")
    return number


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--requests",
        type=_positive_int,
        default=100,
        help="number of GET requests in each workload (default: 100)",
    )
    parser.add_argument(
        "--concurrency",
        type=_positive_int,
        default=8,
        help="maximum URLs submitted in one pool get_many batch (default: 8)",
    )
    parser.add_argument(
        "--pool-size",
        type=_positive_int,
        default=8,
        help="maximum connections maintained by AsyncHTTPPool (default: 8)",
    )
    parser.add_argument(
        "--body-size",
        "--body",
        dest="body_size",
        type=_nonnegative_int,
        default=1024,
        help="response body size in bytes (default: 1024)",
    )
    parser.add_argument(
        "--delay",
        type=_nonnegative_float,
        default=0.0,
        help="deterministic server delay per request in seconds (default: 0)",
    )
    return parser


async def _client_workload(
    url: str,
    expected_body: bytes,
    requests: int,
) -> dict[str, Any]:
    from pyohttp import AsyncHTTPClient

    latencies: list[float] = []
    errors: list[str] = []
    successful = 0
    started = time.perf_counter()
    client = AsyncHTTPClient()
    try:
        for _ in range(requests):
            request_started = time.perf_counter()
            try:
                status, body = await client.get(url)
                if status != 200:
                    raise RuntimeError(f"unexpected HTTP status {status}")
                if body != expected_body:
                    raise RuntimeError("response body mismatch")
            except Exception as exc:
                errors.append(f"{type(exc).__name__}: {exc}")
            else:
                successful += 1
            finally:
                latencies.append(time.perf_counter() - request_started)
    finally:
        client.close()
    elapsed = time.perf_counter() - started
    return _workload_result(
        "client_get",
        requests,
        successful,
        errors,
        latencies,
        elapsed,
        batch_size=1,
    )


async def _pool_workload(
    url: str,
    expected_body: bytes,
    requests: int,
    concurrency: int,
    pool_size: int,
) -> dict[str, Any]:
    from pyohttp import AsyncHTTPPool

    urls = [url] * requests
    latencies: list[float] = []
    errors: list[str] = []
    successful = 0
    started = time.perf_counter()
    pool = AsyncHTTPPool(pool_size)
    try:
        for offset in range(0, requests, concurrency):
            batch = urls[offset : offset + concurrency]
            batch_started = time.perf_counter()
            try:
                results = await pool.get_many(batch)
                if len(results) != len(batch):
                    raise RuntimeError(
                        f"get_many returned {len(results)} results for {len(batch)} URLs"
                    )
                batch_errors: list[str] = []
                for status, body in results:
                    if status != 200:
                        batch_errors.append(f"unexpected HTTP status {status}")
                    elif body != expected_body:
                        batch_errors.append("response body mismatch")
                if batch_errors:
                    errors.extend(batch_errors)
                    successful += len(batch) - len(batch_errors)
                else:
                    successful += len(batch)
            except Exception as exc:
                errors.extend([f"{type(exc).__name__}: {exc}"] * len(batch))
            finally:
                # get_many exposes one completion timestamp for the batch; using
                # that timestamp for each item keeps the accounting explicit and
                # preserves request-count throughput while retaining pool timing.
                batch_elapsed = time.perf_counter() - batch_started
                latencies.extend([batch_elapsed] * len(batch))
    finally:
        pool.close()
    elapsed = time.perf_counter() - started
    return _workload_result(
        "pool_get_many",
        requests,
        successful,
        errors,
        latencies,
        elapsed,
        batch_size=concurrency,
    )


def _workload_result(
    name: str,
    requests: int,
    successful: int,
    errors: Sequence[str],
    latencies: Sequence[float],
    elapsed: float,
    *,
    batch_size: int,
) -> dict[str, Any]:
    return {
        "name": name,
        "requests": requests,
        "successful": successful,
        "failed": requests - successful,
        "response_correct": not errors and successful == requests,
        "errors": list(errors),
        "batch_size": batch_size,
        "elapsed_seconds": elapsed,
        "throughput_requests_per_second": requests / elapsed if elapsed else None,
        "latency_seconds": _latency_summary(latencies),
    }


async def _run(args: argparse.Namespace) -> dict[str, Any]:
    expected_body = _make_body(args.body_size)
    server = LocalHTTPServer(expected_body, args.delay)
    await server.start()
    try:
        client = await _client_workload(server.url, expected_body, args.requests)
        await server.quiesce()
        client_server = server.measurements()

        server.reset_measurements()
        pool = await _pool_workload(
            server.url,
            expected_body,
            args.requests,
            args.concurrency,
            args.pool_size,
        )
        await server.quiesce()
        pool_server = server.measurements()
    finally:
        await server.close()

    return {
        "schema_version": 1,
        "configuration": {
            "requests": args.requests,
            "concurrency": args.concurrency,
            "pool_size": args.pool_size,
            "body_size": args.body_size,
            "delay_seconds": args.delay,
        },
        "workloads": {
            "client_get": {
                **client,
                "server": client_server,
                "bounded_concurrency": {
                    "configured": 1,
                    "observed_max_active_requests": client_server[
                        "max_active_requests"
                    ],
                },
            },
            "pool_get_many": {
                **pool,
                "server": pool_server,
                "bounded_concurrency": {
                    "configured": min(args.concurrency, args.pool_size),
                    "batch_limit": args.concurrency,
                    "pool_size": args.pool_size,
                    "observed_max_active_requests": pool_server[
                        "max_active_requests"
                    ],
                },
            },
        },
    }


def main(argv: Iterable[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    report = asyncio.run(_run(args))
    print(json.dumps(report, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
