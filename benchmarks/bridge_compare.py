#!/usr/bin/env python3
"""Measure the official pyo3 and direct asyncio Future bridges on loopback.

The extension build used for this benchmark must expose
``_bridge_bench_get`` (the official pyo3 future bridge) and
``_bridge_bench_get_direct`` (the direct asyncio Future bridge).  No public or
external HTTP client is involved: a small deterministic HTTP/1.1 fixture serves
the same bytes for every request.
"""
from __future__ import annotations

import argparse
import asyncio
import inspect
import json
import sys
import time
from dataclasses import dataclass
from typing import Any, Awaitable, Callable
from urllib.parse import urlsplit


Response = tuple[int, bytes]
Hook = Callable[[str], Awaitable[Response]]
EXPECTED_BODY = b"pyohttp-bridge-compare-body-v1\n"
# Keep labels stable: they are part of the machine-readable output contract.
BRIDGE_VARIANTS: tuple[tuple[str, str], ...] = (
    ("tokio_future", "_bridge_bench_get"),
    ("direct_asyncio_future", "_bridge_bench_get_direct"),
)
_START_TIMEOUT_SECONDS = 5.0
_REQUEST_TIMEOUT_SECONDS = 5.0
_WORKLOAD_TIMEOUT_SECONDS = 30.0
_CLEANUP_TIMEOUT_SECONDS = 5.0


class BridgeBenchmarkError(RuntimeError):
    """An invalid extension response or bridge lifecycle is benchmark failure."""


def _consume_task_result(task: asyncio.Future[Any]) -> None:
    if task.cancelled():
        return
    try:
        task.exception()
    except BaseException:
        pass


async def _cancel_tasks(
    tasks: tuple[asyncio.Future[Any], ...], *, operation: str
) -> None:
    pending = {task for task in tasks if not task.done()}
    for task in tasks:
        if task.done():
            _consume_task_result(task)
        else:
            task.cancel()
    if not pending:
        return
    done, still_pending = await asyncio.wait(
        pending, timeout=_CLEANUP_TIMEOUT_SECONDS
    )
    for task in done:
        _consume_task_result(task)
    if still_pending:
        for task in still_pending:
            task.add_done_callback(_consume_task_result)
        raise BridgeBenchmarkError(
            f"{operation} did not finish within {_CLEANUP_TIMEOUT_SECONDS:.1f}s"
        )


async def _await_with_timeout(
    awaitable: Awaitable[Any], *, timeout: float, operation: str
) -> Any:
    task = asyncio.ensure_future(awaitable)
    done, pending = await asyncio.wait((task,), timeout=timeout)
    if not pending:
        try:
            return task.result()
        except asyncio.TimeoutError as error:
            raise BridgeBenchmarkError(
                f"{operation} raised a timeout"
            ) from error
    task.cancel()
    done, pending = await asyncio.wait(
        (task,), timeout=_CLEANUP_TIMEOUT_SECONDS
    )
    if pending:
        task.add_done_callback(_consume_task_result)
        raise BridgeBenchmarkError(
            f"{operation} timed out after {timeout:.1f}s and cancellation "
            f"did not finish within {_CLEANUP_TIMEOUT_SECONDS:.1f}s"
        )
    _consume_task_result(task)
    raise BridgeBenchmarkError(
        f"{operation} timed out after {timeout:.1f}s"
    )


class LoopbackFixture:
    """Deterministic HTTP/1.1 server bound only to 127.0.0.1."""

    def __init__(self) -> None:
        self._server: asyncio.Server | None = None
        self._tasks: set[asyncio.Task[None]] = set()
        self._writers: set[asyncio.StreamWriter] = set()
        self.slow_started = asyncio.Event()
        self.release_slow = asyncio.Event()
        self.requests = 0
        self.responses = 0

    @property
    def url(self) -> str:
        if self._server is None or not self._server.sockets:
            raise BridgeBenchmarkError("loopback fixture is not running")
        port = self._server.sockets[0].getsockname()[1]
        return f"http://127.0.0.1:{port}/payload"

    @property
    def slow_url(self) -> str:
        return self.url.replace("/payload", "/slow", 1)

    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self._accept, "127.0.0.1", 0, limit=64 * 1024
        )
        if not self._server.sockets:
            raise BridgeBenchmarkError("loopback fixture failed to bind")

    def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.create_task(self._handle(reader, writer))
        self._tasks.add(task)
        self._writers.add(writer)
        task.add_done_callback(self._tasks.discard)

    async def _handle(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            while True:
                try:
                    header = await reader.readuntil(b"\r\n\r\n")
                except (asyncio.IncompleteReadError, asyncio.LimitOverrunError):
                    return
                line = header.split(b"\r\n", 1)[0].split()
                if len(line) != 3 or line[0] != b"GET" or line[2] != b"HTTP/1.1":
                    return
                target = urlsplit(line[1].decode("ascii", "replace")).path
                self.requests += 1
                if target == "/slow":
                    self.slow_started.set()
                    await self.release_slow.wait()
                writer.write(
                    b"HTTP/1.1 200 OK\r\n"
                    b"Content-Type: application/octet-stream\r\n"
                    b"Content-Length: "
                    + str(len(EXPECTED_BODY)).encode("ascii")
                    + b"\r\nConnection: keep-alive\r\n\r\n"
                    + EXPECTED_BODY
                )
                await writer.drain()
                self.responses += 1
                if b"connection: close" in header.lower():
                    return
        except (ConnectionError, OSError, asyncio.CancelledError):
            raise
        finally:
            self._writers.discard(writer)
            writer.close()
            try:
                await writer.wait_closed()
            except (ConnectionError, OSError, asyncio.CancelledError):
                pass

    async def close(self) -> None:
        self.release_slow.set()
        close_error: BridgeBenchmarkError | None = None
        server = self._server
        self._server = None
        try:
            if server is not None:
                server.close()
                try:
                    await _await_with_timeout(
                        server.wait_closed(),
                        timeout=_CLEANUP_TIMEOUT_SECONDS,
                        operation="loopback fixture server cleanup",
                    )
                except BridgeBenchmarkError:
                    pass

            for writer in tuple(self._writers):
                writer.close()
            current = asyncio.current_task()
            tasks = tuple(task for task in self._tasks if task is not current)
            try:
                await _cancel_tasks(
                    tasks, operation="loopback fixture handler cleanup"
                )
            except BridgeBenchmarkError:
                pass
        finally:
            self._writers.clear()
            self._tasks.clear()
        if close_error is not None:
            raise close_error


@dataclass(frozen=True)
class Variant:
    name: str
    hook_name: str
    hook: Hook


def _percentile(values: list[float], fraction: float) -> float:
    if not values:
        raise BridgeBenchmarkError("cannot calculate a percentile without samples")
    ordered = sorted(values)
    position = (len(ordered) - 1) * fraction
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower)


def _validate_response(result: Any, *, variant: str, expected: bytes) -> Response:
    if not isinstance(result, tuple) or len(result) != 2:
        raise BridgeBenchmarkError(
            f"bridge variant {variant!r} returned {type(result).__name__}; expected (status, body)"
        )
    status, body = result
    if status != 200 or body != expected:
        raise BridgeBenchmarkError(
            f"bridge variant {variant!r} returned invalid response: "
            f"status={status!r}, body_length={len(body) if isinstance(body, bytes) else 'n/a'}"
        )
    return status, body


async def _call(variant: Variant, url: str) -> Response:
    result = variant.hook(url)
    if not inspect.isawaitable(result):
        raise BridgeBenchmarkError(
            f"bridge variant {variant.name!r} hook {variant.hook_name} did not return an awaitable"
        )
    return await result


async def _run_requests(
    variant: Variant,
    url: str,
    count: int,
    concurrency: int,
    *,
    expected: bytes,
    measure: bool,
    phase: str = "workload",
) -> list[float]:
    if count == 0:
        return []
    if concurrency <= 0:
        raise BridgeBenchmarkError(
            f"bridge variant {variant.name!r} {phase} workload has no workers"
        )
    queue: asyncio.Queue[int] = asyncio.Queue()
    for index in range(count):
        queue.put_nowait(index)
    latencies: list[float] = []
    lock = asyncio.Lock()

    async def worker() -> None:
        while True:
            try:
                queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            started = time.perf_counter_ns()
            try:
                result = await _await_with_timeout(
                    _call(variant, url),
                    timeout=_REQUEST_TIMEOUT_SECONDS,
                    operation=(
                        f"bridge variant {variant.name!r} {phase} request"
                    ),
                )
                _validate_response(result, variant=variant.name, expected=expected)
                if measure:
                    async with lock:
                        latencies.append((time.perf_counter_ns() - started) / 1_000_000)
            finally:
                queue.task_done()

    workers = [
        asyncio.create_task(worker()) for _ in range(min(count, concurrency))
    ]
    try:
        await _await_with_timeout(
            asyncio.gather(*workers),
            timeout=_WORKLOAD_TIMEOUT_SECONDS,
            operation=f"bridge variant {variant.name!r} {phase} workload",
        )
    finally:
        await _cancel_tasks(
            tuple(workers),
            operation=f"bridge variant {variant.name!r} {phase} worker cleanup",
        )
    return latencies


async def _check_cancellation(variant: Variant, fixture: LoopbackFixture) -> dict[str, bool]:
    fixture.slow_started.clear()
    fixture.release_slow.clear()
    task = asyncio.create_task(_call(variant, fixture.slow_url))
    try:
        await _await_with_timeout(
            fixture.slow_started.wait(),
            timeout=_REQUEST_TIMEOUT_SECONDS,
            operation=(
                f"bridge variant {variant.name!r} never reached "
                "cancellation fixture"
            ),
        )
        task.cancel()
        fixture.release_slow.set()
        cancelled = False
        try:
            await _await_with_timeout(
                task,
                timeout=_REQUEST_TIMEOUT_SECONDS,
                operation=f"bridge variant {variant.name!r} cancellation",
            )
        except asyncio.CancelledError:
            cancelled = True
        if not cancelled:
            raise BridgeBenchmarkError(
                f"bridge variant {variant.name!r} completed instead of cancelling"
            )
    finally:
        fixture.release_slow.set()
        await _cancel_tasks(
            (task,),
            operation=f"bridge variant {variant.name!r} cancellation cleanup",
        )

    result = await _await_with_timeout(
        _call(variant, fixture.url),
        timeout=_REQUEST_TIMEOUT_SECONDS,
        operation=f"bridge variant {variant.name!r} post-cancellation request",
    )
    _validate_response(result, variant=variant.name, expected=EXPECTED_BODY)
    return {"cancelled": True, "post_cancellation_valid": True}


async def _close_client(client: Any, *, variant: str) -> None:
    close = getattr(client, "close", None)
    if close is None:
        raise BridgeBenchmarkError(
            f"bridge variant {variant!r} client has no close method"
        )
    try:
        result = close()
    except Exception as error:
        raise BridgeBenchmarkError(
            f"bridge variant {variant!r} client cleanup failed"
        ) from error
    if inspect.isawaitable(result):
        await _await_with_timeout(
            result,
            timeout=_CLEANUP_TIMEOUT_SECONDS,
            operation=f"bridge variant {variant!r} client cleanup",
        )


async def _run(args: argparse.Namespace) -> dict[str, Any]:
    try:
        import pyohttp
    except ImportError as error:
        raise BridgeBenchmarkError(
            "cannot import pyohttp; build/install the extension in the repository virtualenv"
        ) from error

    output: list[dict[str, Any]] = []
    for label, hook_name in BRIDGE_VARIANTS:
        client: Any | None = None
        fixture: LoopbackFixture | None = None
        try:
            client = pyohttp.AsyncHTTPClient()
            missing = [name for _, name in BRIDGE_VARIANTS if not hasattr(client, name)]
            if missing:
                names = ", ".join(missing)
                raise BridgeBenchmarkError(
                    f"missing bridge comparison hooks: {names}; rebuild the extension with "
                    "the official pyo3 and direct asyncio Future bridge hooks"
                )
            variant = Variant(label, hook_name, getattr(client, hook_name))
            fixture = LoopbackFixture()
            await _await_with_timeout(
                fixture.start(),
                timeout=_START_TIMEOUT_SECONDS,
                operation=f"bridge variant {variant.name!r} fixture startup",
            )
            cancellation = await _await_with_timeout(
                _check_cancellation(variant, fixture),
                timeout=_WORKLOAD_TIMEOUT_SECONDS,
                operation=f"bridge variant {variant.name!r} cancellation check",
            )
            await _await_with_timeout(
                _run_requests(
                    variant,
                    fixture.url,
                    args.warmup,
                    args.concurrency,
                    expected=EXPECTED_BODY,
                    measure=False,
                    phase="warmup",
                ),
                timeout=_WORKLOAD_TIMEOUT_SECONDS,
                operation=f"bridge variant {variant.name!r} warmup workload",
            )
            started = time.perf_counter()
            latencies = await _await_with_timeout(
                _run_requests(
                    variant,
                    fixture.url,
                    args.requests,
                    args.concurrency,
                    expected=EXPECTED_BODY,
                    measure=True,
                    phase="timed",
                ),
                timeout=_WORKLOAD_TIMEOUT_SECONDS,
                operation=f"bridge variant {variant.name!r} timed workload",
            )
            elapsed = time.perf_counter() - started
            output.append(
                {
                    "name": variant.name,
                    "hook": variant.hook_name,
                    "requests": args.requests,
                    "warmup": args.warmup,
                    "concurrency": args.concurrency,
                    "responses_validated": len(latencies),
                    "latency_ms": {
                        "p50": _percentile(latencies, 0.50),
                        "p95": _percentile(latencies, 0.95),
                        "p99": _percentile(latencies, 0.99),
                    },
                    "throughput_rps": args.requests / elapsed,
                    "cancellation": cancellation,
                }
            )
        finally:
            cleanup_errors: list[BaseException] = []
            if client is not None:
                try:
                    await _close_client(client, variant=label)
                except BaseException as error:
                    cleanup_errors.append(error)
            if fixture is not None:
                try:
                    await _await_with_timeout(
                        fixture.close(),
                        timeout=_CLEANUP_TIMEOUT_SECONDS * 2,
                        operation=f"bridge variant {label!r} fixture cleanup",
                    )
                except BaseException as error:
                    cleanup_errors.append(error)
            if cleanup_errors:
                raise cleanup_errors[0]
    return {
        "fixture": "127.0.0.1",
        "body_bytes": len(EXPECTED_BODY),
        "variants": output,
    }


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--requests", type=int, default=500, help="timed requests per variant")
    parser.add_argument("--warmup", type=int, default=25, help="untimed warmup requests per variant")
    parser.add_argument("--concurrency", type=int, default=16, help="maximum in-flight requests")
    return parser


def main() -> int:
    args = _parser().parse_args()
    if args.requests <= 0 or args.warmup < 0 or args.concurrency <= 0:
        raise SystemExit("--requests and --concurrency must be positive; --warmup cannot be negative")
    try:
        result = asyncio.run(_run(args))
    except BridgeBenchmarkError as error:
        print(f"bridge_compare: {error}", file=sys.stderr)
        return 2
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
