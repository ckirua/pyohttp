"""Fair, deterministic local HTTP benchmark matrix (schema v2).

Only loopback fixtures are used.  Each timed request has its own clock and
complete-body validation; scheduling uses a bounded worker queue so a large
request count cannot create an unbounded task set.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import resource
import shutil
import ssl
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, List, Optional, Sequence, Set, Tuple

Response = Tuple[int, bytes]
FetchOne = Callable[[str], Awaitable[Response]]


class LocalHTTPServer:
    """Deterministic HTTP/1.1 loopback fixture, optionally wrapped in TLS."""

    def __init__(self, body_size: int, delay: float, scheme: str = "http", certfile: Optional[str] = None, keyfile: Optional[str] = None) -> None:
        self.body = _make_body(body_size)
        self.delay = delay
        self.scheme = scheme
        self.certfile = certfile
        self.keyfile = keyfile
        self._server: Optional[asyncio.AbstractServer] = None
        self.host = "127.0.0.1"
        self.port = 0
        self._connections = self._active_connections = self._requests = 0
        self._responses = self._bytes_sent = self._errors = 0
        self._handler_tasks: Set[asyncio.Task[Any]] = set()
        self._writers: Set[asyncio.StreamWriter] = set()

    async def start(self) -> None:
        context = None
        if self.scheme == "https":
            if not self.certfile or not self.keyfile:
                raise RuntimeError("HTTPS fixture certificate unavailable (set --certfile and --keyfile)")
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(self.certfile, self.keyfile)
        self._server = await asyncio.start_server(self._accept, self.host, 0, limit=64 * 1024, ssl=context)
        sockets = self._server.sockets or []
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
        """Close accepted streams and wait until every fixture handler exits."""
        current = asyncio.current_task()
        while self._writers or any(
            task is not current for task in self._handler_tasks
        ):
            writers = tuple(self._writers)
            for writer in writers:
                writer.close()
            if writers:
                await asyncio.gather(
                    *(writer.wait_closed() for writer in writers),
                    return_exceptions=True,
                )
            tasks = tuple(
                task for task in self._handler_tasks
                if task is not current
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
        return f"{self.scheme}://{self.host}:{self.port}/payload"

    def reset_counters(self) -> None:
        if self._active_connections or self._handler_tasks or self._writers:
            raise RuntimeError("cannot reset fixture counters while handlers are active")
        self._connections = self._active_connections = self._requests = 0
        self._responses = self._bytes_sent = self._errors = 0

    def counters(self) -> Dict[str, int]:
        return {"connections": self._connections, "active_connections": self._active_connections, "requests": self._requests, "responses": self._responses, "bytes_sent": self._bytes_sent, "errors": self._errors}

    def _accept(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        task = asyncio.create_task(self._handle(reader, writer))
        self._handler_tasks.add(task)
        self._writers.add(writer)

        def finished(completed: asyncio.Task[Any]) -> None:
            self._handler_tasks.discard(completed)
            self._writers.discard(writer)

        task.add_done_callback(finished)

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        self._connections += 1
        self._active_connections += 1
        try:
            while True:
                try:
                    block = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=30.0)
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
                close_requested = any(line.lower() == b"connection: close" for line in header_lines)
                if self.delay:
                    await asyncio.sleep(self.delay)
                await self._write_response(writer, 200, self.body)
                if close_requested:
                    break
        except asyncio.CancelledError:
            raise
        except (ConnectionError, OSError):
            self._errors += 1
        except Exception:
            self._errors += 1
        finally:
            self._active_connections -= 1
            self._writers.discard(writer)
            writer.close()
            try:
                await writer.wait_closed()
            except (ConnectionError, asyncio.CancelledError):
                pass
            finally:
                if task is not None:
                    self._handler_tasks.discard(task)

    async def _write_response(self, writer: asyncio.StreamWriter, status: int, body: bytes) -> None:
        reason = b"OK" if status == 200 else b"Bad Request"
        writer.write(b"HTTP/1.1 " + str(status).encode() + b" " + reason + b"\r\nContent-Type: application/octet-stream\r\nContent-Length: " + str(len(body)).encode() + b"\r\nConnection: keep-alive\r\n\r\n" + body)
        await writer.drain()
        self._responses += 1
        self._bytes_sent += len(body)


def _make_body(size: int) -> bytes:
    pattern = b"pyohttp-benchmark-body-0123456789\n"
    return b"" if size <= 0 else (pattern * ((size + len(pattern) - 1) // len(pattern)))[:size]


@dataclass
class ResourceMeter:
    started: float = 0.0
    process_started: float = 0.0
    cpu_start: Optional[float] = None
    rss_start: Optional[int] = None
    rss_end: Optional[int] = None
    cpu_end: Optional[float] = None
    source: str = "process_time/resource"

    def start(self) -> None:
        self.started = time.perf_counter()
        self.process_started = time.process_time()
        try:
            import psutil  # type: ignore
            process = psutil.Process(os.getpid())
            self.rss_start = int(process.memory_info().rss)
            times = process.cpu_times()
            self.cpu_start = float(times.user + times.system)
            self.source = "psutil"
        except Exception:
            self.cpu_start = self.process_started

    def finish(self) -> Dict[str, Any]:
        elapsed = max(0.0, time.perf_counter() - self.started)
        self.cpu_end = time.process_time()
        if self.source == "psutil":
            try:
                import psutil  # type: ignore
                process = psutil.Process(os.getpid())
                self.rss_end = int(process.memory_info().rss)
                times = process.cpu_times()
                self.cpu_end = float(times.user + times.system)
            except Exception:
                self.source = "process_time/resource"
        if self.source != "psutil":
            try:
                self.rss_end = int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss) * 1024
            except Exception:
                self.rss_end = None
        return {"elapsed_seconds": elapsed, "cpu_seconds": max(0.0, (self.cpu_end or 0.0) - (self.cpu_start or self.process_started)), "rss_bytes": self.rss_end, "resource_source": self.source}


class ResultCollector:
    def __init__(self, expected_body: bytes) -> None:
        self.expected_body = expected_body
        self.service_latencies: List[float] = []
        self.queue_delays: List[float] = []
        self.sojourn_times: List[float] = []
        self.successful = self.response_bytes = 0
        self.errors: List[Dict[str, Any]] = []

    def error(self, phase: str, message: str, **fields: Any) -> None:
        if len(self.errors) < 100:
            self.errors.append({"phase": phase, "message": message, **fields})

    def response(
        self,
        phase: str,
        index: int,
        result: Any,
        request_started: float,
        admitted_at: float,
    ) -> None:
        if not isinstance(result, tuple) or len(result) != 2:
            self.error(phase, "client returned malformed response", request=index)
            return
        status, body = result
        if not isinstance(body, (bytes, bytearray)):
            self.error(phase, "client returned a non-bytes body", request=index)
            return
        if phase == "timed":
            self.response_bytes += len(body)
        if status != 200:
            self.error(phase, "unexpected HTTP status", request=index, status=status)
            return
        if bytes(body) != self.expected_body:
            self.error(
                phase,
                "complete response body mismatch",
                request=index,
                expected_bytes=len(self.expected_body),
                actual_bytes=len(body),
            )
            return
        completed = time.perf_counter()
        if phase == "timed":
            self.successful += 1
            self.service_latencies.append(completed - request_started)
            self.queue_delays.append(request_started - admitted_at)
            self.sojourn_times.append(completed - admitted_at)


def _percentile(values: Sequence[float], fraction: float) -> Optional[float]:
    if not values:
        return None
    ordered = sorted(values)
    position = (len(ordered) - 1) * fraction
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower)


def _distribution(values: Sequence[float]) -> Dict[str, Optional[float]]:
    return {
        "p50": _percentile(values, .50),
        "p95": _percentile(values, .95),
        "p99": _percentile(values, .99),
        "max": max(values) if values else None,
    }

_DIAGNOSTIC_COMPONENTS = (
    "python_to_tokio_start_ns",
    "rust_request_body_ns",
    "rust_response_build_ns",
    "tokio_to_python_resume_ns",
    "rust_future_ns",
    "total_ns",
)


def _diagnostic_summary(records: Sequence[Dict[str, int]]) -> Dict[str, Any]:
    component_values = {
        name: [record[name] for record in records]
        for name in _DIAGNOSTIC_COMPONENTS
    }
    instant_deltas = [record["instant_delta_ns"] for record in records]
    return {
        "sample_count": len(records),
        "component_percentiles_ns": {
            name.removesuffix("_ns"): _distribution(values)
            for name, values in component_values.items()
        },
        "component_sums_ns": {
            name.removesuffix("_ns"): sum(values)
            for name, values in component_values.items()
        },
        "component_sum_percentiles_ns": _distribution(
            [record["component_sum_ns"] for record in records]
        ),
        "sum_invariant_violations": sum(
            record["component_sum_ns"] != record["total_ns"]
            or (
                record["rust_request_body_ns"]
                + record["rust_response_build_ns"]
                != record["rust_future_ns"]
            )
            for record in records
        ),
        "instant_cross_check": {
            "rust_request_body_instant_percentiles_ns": _distribution(
                [record["rust_request_body_instant_ns"] for record in records]
            ),
            "delta_percentiles_ns": _distribution(instant_deltas),
            "absolute_delta_percentiles_ns": _distribution(
                [abs(value) for value in instant_deltas]
            ),
            "delta_sum_ns": sum(instant_deltas),
        },
    }


def _counter_delta(before: Dict[str, int], after: Dict[str, int]) -> Dict[str, int]:
    return {name: after.get(name, 0) - before.get(name, 0) for name in sorted(set(before) | set(after))}


def _counter_phase_report(snapshots: Dict[str, Dict[str, int]], synchronized: bool) -> Dict[str, Any]:
    deltas: Dict[str, Dict[str, int]] = {}
    for phase in ("cancellation", "warmup", "timed"):
        before = snapshots.get(f"{phase}_start")
        after = snapshots.get(f"{phase}_end")
        if before is not None and after is not None:
            deltas[phase] = _counter_delta(before, after)
    return {
        "scope": "parent-fixture" if synchronized else "in-process-fixture",
        "synchronized": synchronized,
        "snapshots": snapshots,
        "deltas": deltas,
        "timed_excludes_cancellation_and_warmup": "timed" in deltas,
    }


def _connection_capacity_semantics(backend: str, configured: int) -> Dict[str, Any]:
    if backend == "pyohttp":
        return {
            "kind": "idle_connections_per_host",
            "configured_value": configured,
            "applied_to_library": True,
            "limits_active_connections": False,
            "active_connection_limit": None,
            "description": "AsyncHTTPPool size limits retained idle connections per host, not concurrent active connections.",
        }
    if backend == "asynchttpclient":
        return {
            "kind": "unbounded_by_client",
            "configured_value": configured,
            "applied_to_library": False,
            "limits_active_connections": False,
            "active_connection_limit": None,
            "description": "AsyncHTTPClient has no connection-capacity option; benchmark request capacity alone bounds in-flight work.",
        }
    return {
        "kind": "active_connection_limit",
        "configured_value": configured,
        "applied_to_library": True,
        "limits_active_connections": True,
        "active_connection_limit": configured,
        "description": (
            "aiohttp TCPConnector.limit bounds simultaneous connections."
            if backend == "aiohttp"
            else "httpx max_connections bounds simultaneous connections."
        ),
    }


async def _run_workload(fetch_one: FetchOne, url: str, requests: int, batch_size: int, concurrency: int, request_capacity: int, collector: ResultCollector, phase: str) -> float:
    """Run arithmetically generated bounded batches and measure request timings."""
    started = time.perf_counter()
    queue: asyncio.Queue[Optional[Tuple[int, int, float]]] = asyncio.Queue(
        maxsize=max(1, concurrency * 2)
    )
    request_slots = asyncio.Semaphore(max(1, request_capacity))
    batch_count = (requests + batch_size - 1) // batch_size
    worker_count = max(1, min(concurrency, request_capacity, batch_count or 1))
    per_batch_tasks = max(1, (request_capacity + worker_count - 1) // worker_count)

    async def worker() -> None:
        while True:
            item = await queue.get()
            try:
                if item is None:
                    return
                start, count, admitted_at = item

                async def one(index: int) -> None:
                    async with request_slots:
                        request_started = time.perf_counter()
                        try:
                            result = await fetch_one(url)
                        except asyncio.CancelledError:
                            raise
                        except Exception as exc:
                            collector.error(
                                phase,
                                str(exc),
                                request=index,
                                error_type=type(exc).__name__,
                            )
                        else:
                            collector.response(
                                phase,
                                index,
                                result,
                                request_started,
                                admitted_at,
                            )

                for offset in range(0, count, per_batch_tasks):
                    wave_count = min(per_batch_tasks, count - offset)
                    await asyncio.gather(
                        *(one(start + offset + index) for index in range(wave_count))
                    )
            finally:
                queue.task_done()

    workers = [asyncio.create_task(worker()) for _ in range(worker_count)]
    try:
        for start in range(0, requests, batch_size):
            count = min(batch_size, requests - start)
            admitted_at = time.perf_counter()
            await queue.put((start, count, admitted_at))
        for _ in workers:
            await queue.put(None)
        await queue.join()
        await asyncio.gather(*workers)
    finally:
        for task in workers:
            if not task.done():
                task.cancel()
        await asyncio.gather(*workers, return_exceptions=True)
    return time.perf_counter() - started


async def _emit_parent_phase(args: argparse.Namespace, phase: str, event: str) -> None:
    if not getattr(args, "_phase_sync", False):
        return
    message = {"benchmark_message": "fixture_phase", "phase": phase, "event": event}
    print(json.dumps(message, separators=(",", ":"), sort_keys=True), flush=True)
    acknowledgement = await asyncio.to_thread(sys.stdin.readline)
    if not acknowledgement:
        raise RuntimeError(f"parent did not acknowledge {phase} {event} boundary")
    try:
        payload = json.loads(acknowledgement)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"parent sent invalid {phase} {event} acknowledgement") from exc
    if payload.get("benchmark_message") != "fixture_phase_ack" or payload.get("phase") != phase or payload.get("event") != event:
        raise RuntimeError(f"parent sent mismatched {phase} {event} acknowledgement")


async def _benchmark_backend(backend: str, module: Any, args: argparse.Namespace, server: LocalHTTPServer, concurrency: int, batch_size: int) -> Dict[str, Any]:
    request_total = args.requests * args.repetitions
    connection_capacity = args.connection_capacity or max(1, concurrency * batch_size)
    request_capacity = args.request_capacity or max(1, concurrency * batch_size)
    connection_semantics = _connection_capacity_semantics(backend, connection_capacity)
    base: Dict[str, Any] = {
        "backend": backend, "scheme": server.scheme, "status": "ok", "unsupported": False,
        "requests": args.requests, "total_requests": request_total, "concurrency": concurrency, "batch_size": batch_size,
        "ordered_batch_mode": batch_size > 1,
        "body_size": args.body_size, "delay": args.delay, "warmup": args.warmup, "repetitions": args.repetitions,
        "capacity": {
            "connections": connection_capacity,
            "requests": request_capacity,
            "workers": min(concurrency, request_capacity),
            "workload_in_flight_limit": request_capacity,
            "connection_semantics": connection_semantics,
        },
        "connection_capacity_semantics": connection_semantics,
        "successful": 0, "response_bytes": 0,
        "latency_seconds": {"p50": None, "p95": None, "p99": None, "max": None},
        "queue_delay_seconds": {"p50": None, "p95": None, "p99": None, "max": None},
        "sojourn_seconds": {"p50": None, "p95": None, "p99": None, "max": None},
        "repetition_metrics": [],
        "throughput_requests_per_second": 0.0, "elapsed_seconds": 0.0, "cpu_seconds": None, "rss_bytes": None,
        "resource_source": None, "server_counters": {}, "server_counter_phases": {},
        "cancellation": {"cancelled": False, "post_cancel_ok": False, "errors": []}, "errors": [], "error_count": 0,
        "measurement": {
            "scope": "backend-run",
            "isolated": getattr(args, "_child_backend", None) is not None,
            "pid": os.getpid() if getattr(args, "_child_backend", None) is not None else None,
            "parent_pid": getattr(args, "_parent_pid", None),
            "latency_definitions": {
                "queue_delay_seconds": "batch admission until the request acquires a benchmark request slot",
                "latency_seconds": "client call start until complete response body is received and validated",
                "sojourn_seconds": "batch admission until complete response body is received and validated",
            },
        },
    }
    if module is None:
        base.update(status="unsupported", unsupported=True, errors=[{"phase": "setup", "type": "missing_library", "message": f"{backend} is not installed"}], error_count=1)
        return base
    pool = session = client = async_http_client = None
    pyohttp_tls = verified_ssl_context = None
    phase_snapshots: Dict[str, Dict[str, int]] = {}
    diagnostic_sample_id = 0
    diagnostic_records: List[Dict[str, int]] = []
    diagnostic_repetitions: List[Dict[str, Any]] = []

    async def boundary(phase: str, event: str) -> None:
        await _emit_parent_phase(args, phase, event)
        phase_snapshots[f"{phase}_{event}"] = server.counters()

    if server.scheme == "https":
        try:
            if not server.certfile:
                raise RuntimeError("fixture certificate path is missing")
            if backend in ("pyohttp", "asynchttpclient"):
                pyohttp_tls = module.TLSConfig(
                    ca_pem=Path(server.certfile).read_bytes(),
                    use_native_roots=True,
                )
            else:
                verified_ssl_context = ssl.create_default_context()
                verified_ssl_context.load_verify_locations(cafile=server.certfile)
        except Exception as exc:
            message = f"{backend} could not configure verified HTTPS trust: {type(exc).__name__}: {exc}"
            base.update(
                status="error",
                errors=[{"phase": "setup", "type": "tls_trust_configuration", "message": message}],
                error_count=1,
            )
            return base
    try:
        if backend == "pyohttp":
            pool = module.AsyncHTTPPool(connection_capacity, tls=pyohttp_tls)
            async def fetch_one(url: str) -> Response:
                return await pool.get(url)
        elif backend == "asynchttpclient":
            async_http_client = module.AsyncHTTPClient(tls=pyohttp_tls)
            async def fetch_one(url: str) -> Response:
                return await async_http_client.get(url)
            if args.diagnostics:
                required = (
                    "_diagnostic_start",
                    "_diagnostic_get",
                    "_diagnostic_mark_resumed",
                    "_diagnostic_drain",
                )
                missing = [name for name in required if not hasattr(async_http_client, name)]
                if missing:
                    raise RuntimeError(
                        "diagnostics feature is unavailable in this pyohttp build "
                        f"(missing {', '.join(missing)})"
                    )
                async_http_client._diagnostic_start(max(1, request_total, args.warmup + 2))

                async def fetch_one(url: str) -> Response:
                    nonlocal diagnostic_sample_id
                    sample_id = diagnostic_sample_id
                    diagnostic_sample_id += 1
                    python_started_ns = time.perf_counter_ns()
                    result = await async_http_client._diagnostic_get(
                        url, sample_id, python_started_ns
                    )
                    python_resumed_ns = time.perf_counter_ns()
                    if not async_http_client._diagnostic_mark_resumed(
                        sample_id, python_resumed_ns
                    ):
                        raise RuntimeError(
                            f"diagnostic sample {sample_id} could not be finalized"
                        )
                    return result
        elif backend == "aiohttp":
            connector = module.TCPConnector(limit=connection_capacity, force_close=False, ssl=verified_ssl_context)
            session = module.ClientSession(connector=connector, trust_env=False)
            async def fetch_one(url: str) -> Response:
                async with session.get(url) as response:
                    return response.status, await response.read()
        else:
            client = module.AsyncClient(http2=False, trust_env=False, verify=verified_ssl_context if server.scheme == "https" else True, limits=module.Limits(max_connections=connection_capacity, max_keepalive_connections=connection_capacity))
            async def fetch_one(url: str) -> Response:
                response = await client.get(url)
                return response.status_code, response.content
        cancel_errors: List[Dict[str, Any]] = []
        await boundary("cancellation", "start")
        cancellation_task = asyncio.create_task(fetch_one(server.url))
        await asyncio.sleep(0)
        cancellation_task.cancel()
        cancelled = False
        try:
            await cancellation_task
        except asyncio.CancelledError:
            cancelled = True
        except Exception as exc:
            cancel_errors.append({"type": type(exc).__name__, "message": str(exc)})
        try:
            check = await fetch_one(server.url)
            valid_post = check == (200, server.body)
            if not valid_post:
                cancel_errors.append({"type": "validation", "message": "post-cancel response failed complete-body validation"})
        except Exception as exc:
            valid_post = False
            cancel_errors.append({"type": type(exc).__name__, "message": str(exc)})
        await boundary("cancellation", "end")
        base["cancellation"] = {"cancelled": cancelled, "count": int(cancelled), "post_cancel_ok": valid_post, "errors": cancel_errors}
        if args.diagnostics:
            async_http_client._diagnostic_drain()
        collector = ResultCollector(server.body)
        await boundary("warmup", "start")
        for _ in range(args.warmup):
            await _run_workload(fetch_one, server.url, 1, 1, concurrency, request_capacity, collector, "warmup")
        await boundary("warmup", "end")
        if args.diagnostics:
            async_http_client._diagnostic_drain()
        await boundary("timed", "start")
        meter = ResourceMeter()
        meter.start()
        elapsed = 0.0
        repetitions: List[Dict[str, Any]] = []
        for repetition in range(args.repetitions):
            if args.diagnostics:
                async_http_client._diagnostic_start(args.requests)
            successful_before = collector.successful
            service_before = len(collector.service_latencies)
            queue_before = len(collector.queue_delays)
            sojourn_before = len(collector.sojourn_times)
            repetition_elapsed = await _run_workload(fetch_one, server.url, args.requests, batch_size, concurrency, request_capacity, collector, "timed")
            elapsed += repetition_elapsed
            repetition_successful = collector.successful - successful_before
            repetition_diagnostics = None
            if args.diagnostics:
                drained = async_http_client._diagnostic_drain()
                raw_records = drained["records"]
                diagnostic_records.extend(raw_records)
                repetition_diagnostics = {
                    "repetition": repetition,
                    "pending": drained["pending"],
                    "dropped": drained["dropped"],
                    "summary": _diagnostic_summary(raw_records),
                }
                diagnostic_repetitions.append(repetition_diagnostics)
            repetitions.append({
                "repetition": repetition,
                "attempted_requests": args.requests,
                "request_count": repetition_successful,
                "successful": repetition_successful,
                "elapsed_seconds": repetition_elapsed,
                "latency_seconds": _distribution(collector.service_latencies[service_before:]),
                "queue_delay_seconds": _distribution(collector.queue_delays[queue_before:]),
                "sojourn_seconds": _distribution(collector.sojourn_times[sojourn_before:]),
                "throughput_requests_per_second": repetition_successful / repetition_elapsed if repetition_elapsed else 0.0,
            })
            if repetition_diagnostics is not None:
                repetitions[-1]["diagnostics"] = repetition_diagnostics
        resource_metrics = meter.finish()
        await boundary("timed", "end")
        base.update(resource_metrics)
        base["elapsed_seconds"] = elapsed
        base["successful"] = collector.successful
        base["response_bytes"] = collector.response_bytes
        base["latency_seconds"] = _distribution(collector.service_latencies)
        base["queue_delay_seconds"] = _distribution(collector.queue_delays)
        base["sojourn_seconds"] = _distribution(collector.sojourn_times)
        base["repetition_metrics"] = repetitions
        base["throughput_requests_per_second"] = collector.successful / elapsed if elapsed else 0.0
        if args.diagnostics:
            base["diagnostics"] = {
                "enabled": True,
                "clock": "time.perf_counter_ns",
                "raw_records": diagnostic_records,
                "summary": _diagnostic_summary(diagnostic_records),
                "repetitions": diagnostic_repetitions,
                "overhead_caveat": (
                    "Opt-in timings include Python clock calls, GIL attachment, "
                    "record bookkeeping, and benchmark mark-resumed work; they "
                    "do not represent default-build overhead."
                ),
            }
        counter_report = _counter_phase_report(phase_snapshots, synchronized=False)
        base["server_counter_phases"] = counter_report
        base["server_counters"] = counter_report["deltas"].get("timed", server.counters())
        base["errors"] = collector.errors + cancel_errors
        base["error_count"] = len(base["errors"])
        if base["errors"]:
            base["status"] = "error"
        return base
    except Exception as exc:
        base.update(status="error", errors=[{"phase": "setup", "type": type(exc).__name__, "message": str(exc)}], error_count=1, server_counters=server.counters())
        return base
    finally:
        if pool is not None:
            pool.close()
        if session is not None:
            await session.close()
        if client is not None:
            await client.aclose()
        if async_http_client is not None:
            async_http_client.close()

async def _run_isolated_backend(
    backend: str,
    args: argparse.Namespace,
    server: LocalHTTPServer,
    concurrency: int,
    batch_size: int,
    certfile: Optional[str] = None,
    keyfile: Optional[str] = None,
    fixture_error: Optional[str] = None,
) -> Dict[str, Any]:
    """Run one matrix cell in a fresh child while the parent serves the fixture."""
    command = [
        sys.executable,
        str(Path(__file__).resolve()),
        "--_child-backend",
        backend,
        "--_parent-pid",
        str(os.getpid()),
        "--scheme",
        server.scheme,
        "--concurrency",
        str(concurrency),
        "--batch-size",
        str(batch_size),
        "--requests",
        str(args.requests),
        "--body-size",
        str(args.body_size),
        "--delay",
        str(args.delay),
        "--warmup",
        str(args.warmup),
        "--repetitions",
        str(args.repetitions),
        "--_phase-sync",
    ]
    if args.diagnostics:
        command.append("--diagnostics")
    if args.connection_capacity is not None:
        command.extend(["--connection-capacity", str(args.connection_capacity)])
    if args.request_capacity is not None:
        command.extend(["--request-capacity", str(args.request_capacity)])
    if certfile and keyfile:
        command.extend(["--certfile", certfile, "--keyfile", keyfile])
    if fixture_error:
        command.extend(["--_fixture-error", fixture_error])
    else:
        command.extend(["--_fixture-host", server.host, "--_fixture-port", str(server.port)])

    child = await asyncio.create_subprocess_exec(
        *command,
        cwd=str(Path.cwd()),
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    output_lines: List[str] = []
    phase_snapshots: Dict[str, Dict[str, int]] = {}

    async def read_child_stdout() -> None:
        assert child.stdout is not None
        while True:
            line_bytes = await child.stdout.readline()
            if not line_bytes:
                return
            line = line_bytes.decode("utf-8", errors="replace").strip()
            if not line:
                continue
            try:
                message = json.loads(line)
            except json.JSONDecodeError:
                output_lines.append(line)
                continue
            if isinstance(message, dict) and message.get("benchmark_message") == "fixture_phase":
                phase = str(message.get("phase"))
                event = str(message.get("event"))
                phase_snapshots[f"{phase}_{event}"] = server.counters()
                if child.stdin is not None:
                    acknowledgement = {
                        "benchmark_message": "fixture_phase_ack",
                        "phase": phase,
                        "event": event,
                    }
                    child.stdin.write((json.dumps(acknowledgement, separators=(",", ":")) + "\n").encode())
                    await child.stdin.drain()
            else:
                output_lines.append(line)

    stdout_task = asyncio.create_task(read_child_stdout())
    assert child.stderr is not None
    stderr_task = asyncio.create_task(child.stderr.read())
    returncode = await child.wait()
    await stdout_task
    stderr_bytes = await stderr_task
    child_pid = child.pid
    child_stderr = stderr_bytes.decode("utf-8", errors="replace")
    if not fixture_error:
        await server.quiesce()
    try:
        payload = json.loads(output_lines[-1]) if output_lines else None
        result = payload["result"] if isinstance(payload, dict) else None
        if not isinstance(result, dict):
            raise ValueError("child output did not contain a result object")
    except Exception as exc:
        message = f"isolated child failed: {type(exc).__name__}: {exc}"
        stderr = child_stderr.strip()
        if stderr:
            message += f" ({stderr[-1000:]})"
        connection_capacity = args.connection_capacity or max(1, concurrency * batch_size)
        request_capacity = args.request_capacity or max(1, concurrency * batch_size)
        connection_semantics = _connection_capacity_semantics(backend, connection_capacity)
        result = {
            "backend": backend,
            "scheme": server.scheme,
            "status": "error",
            "unsupported": False,
            "requests": args.requests,
            "total_requests": args.requests * args.repetitions,
            "concurrency": concurrency,
            "batch_size": batch_size,
            "ordered_batch_mode": batch_size > 1,
            "body_size": args.body_size,
            "delay": args.delay,
            "warmup": args.warmup,
            "repetitions": args.repetitions,
            "capacity": {
                "connections": connection_capacity,
                "requests": request_capacity,
                "workers": min(concurrency, request_capacity),
                "workload_in_flight_limit": request_capacity,
                "connection_semantics": connection_semantics,
            },
            "connection_capacity_semantics": connection_semantics,
            "successful": 0,
            "response_bytes": 0,
            "latency_seconds": {"p50": None, "p95": None, "p99": None, "max": None},
            "queue_delay_seconds": {"p50": None, "p95": None, "p99": None, "max": None},
            "sojourn_seconds": {"p50": None, "p95": None, "p99": None, "max": None},
            "repetition_metrics": [],
            "throughput_requests_per_second": 0.0,
            "elapsed_seconds": 0.0,
            "cpu_seconds": None,
            "rss_bytes": None,
            "resource_source": None,
            "server_counters": {},
            "server_counter_phases": {},
            "cancellation": {"cancelled": False, "post_cancel_ok": False, "errors": []},
            "errors": [{"phase": "isolation", "type": "child_process", "message": message}],
            "error_count": 1,
            "measurement": {"scope": "backend-run", "isolated": True, "pid": child_pid},
        }
    result.setdefault("measurement", {})
    result["measurement"].update(isolated=True, pid=int(result["measurement"].get("pid") or child_pid))
    if returncode != 0 and result.get("status") == "ok":
        result.update(
            status="error",
            errors=list(result.get("errors") or []) + [
                {"phase": "isolation", "type": "child_exit", "message": f"child exited with status {returncode}"}
            ],
        )
        result["error_count"] = len(result["errors"])
    if not fixture_error:
        counter_report = _counter_phase_report(phase_snapshots, synchronized=True)
        result["server_counter_phases"] = counter_report
        result["server_counters"] = counter_report["deltas"].get("timed", server.counters())
    return result


async def _child_main(args: argparse.Namespace) -> Dict[str, Any]:
    """Execute exactly one backend cell for the parent isolation boundary."""
    backend = args._child_backend
    server = LocalHTTPServer(args.body_size, args.delay, args.scheme, args.certfile, args.keyfile)
    if args._fixture_host and args._fixture_port:
        server.host = args._fixture_host
        server.port = args._fixture_port
    result = await _benchmark_backend(
        backend,
        _load_client(backend),
        args,
        server,
        args.concurrency,
        args.batch_size,
    )
    if args._fixture_error:
        result.update(
            status="unsupported",
            unsupported=True,
            errors=[{"phase": "fixture", "type": "https_unavailable", "message": args._fixture_error}],
            error_count=1,
        )
    return {"schema_version": 2, "result": result}

def _load_client(name: str) -> Any:
    try:
        if name in ("pyohttp", "asynchttpclient"):
            import pyohttp
            return pyohttp
        if name == "aiohttp":
            import aiohttp
            return aiohttp
        import httpx
        return httpx
    except Exception:
        return None


def _csv_ints(value: str) -> List[int]:
    values = [_positive_int(item.strip()) for item in value.split(",") if item.strip()]
    if not values:
        raise argparse.ArgumentTypeError("must contain at least one integer")
    return values


def _csv_schemes(value: str) -> List[str]:
    values = [item.strip().lower() for item in value.split(",") if item.strip()]
    if not values or any(item not in ("http", "https") for item in values):
        raise argparse.ArgumentTypeError("schemes must be http and/or https")
    return values


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Compare async HTTP clients using deterministic loopback HTTP/HTTPS fixtures")
    parser.add_argument("--client", choices=("all", "pyohttp", "aiohttp", "httpx", "asynchttpclient"), default="all")
    parser.add_argument("--schemes", type=_csv_schemes, default=["http"], help="comma-separated schemes (http,https)")
    parser.add_argument("--scheme", choices=("http", "https"), dest="scheme", help="compatibility alias for one scheme")
    parser.add_argument("--concurrencies", type=_csv_ints, default=None, help="comma-separated concurrency values")
    parser.add_argument("--batch-sizes", type=_csv_ints, default=None, help="comma-separated batch values")
    parser.add_argument("--requests", type=_positive_int, default=100)
    parser.add_argument("--concurrency", type=_positive_int, default=10)
    parser.add_argument("--batch-size", type=_positive_int, default=1)
    parser.add_argument("--connection-capacity", type=_positive_int, default=None)
    parser.add_argument("--request-capacity", type=_positive_int, default=None)
    parser.add_argument("--body-size", type=_nonnegative_int, default=1024)
    parser.add_argument("--delay", type=_nonnegative_float, default=0.0)
    parser.add_argument("--warmup", type=_nonnegative_int, default=10)
    parser.add_argument("--repetitions", type=_positive_int, default=3)
    parser.add_argument(
        "--trials",
        type=_positive_int,
        default=1,
        help="fresh-process trials per backend and matrix cell (parent only)",
    )
    parser.add_argument("--seed", type=int, default=0, help="seed for deterministic backend ordering")
    parser.add_argument("--backend-order", choices=("balanced", "randomized", "fixed"), default="balanced", help="backend ordering policy for each matrix block")
    parser.add_argument("--certfile", default=os.environ.get("PYOHTTP_BENCHMARK_CERT"))
    parser.add_argument("--keyfile", default=os.environ.get("PYOHTTP_BENCHMARK_KEY"))
    parser.add_argument("--output", default="-", help="JSON output path, or '-' for stdout")
    parser.add_argument(
        "--diagnostics",
        action="store_true",
        help="attribute AsyncHTTPClient bridge timing (requires a diagnostics-feature build)",
    )
    isolation = parser.add_mutually_exclusive_group()
    isolation.add_argument("--isolate", dest="isolate", action="store_true", default=True, help="run each matrix cell in a fresh child process (default)")
    isolation.add_argument("--legacy-in-process", dest="isolate", action="store_false", help="run matrix cells in the parent process")
    parser.add_argument("--_child-backend", default=None, help=argparse.SUPPRESS)
    parser.add_argument("--_parent-pid", type=int, default=None, help=argparse.SUPPRESS)
    parser.add_argument("--_fixture-host", default=None, help=argparse.SUPPRESS)
    parser.add_argument("--_fixture-port", type=int, default=None, help=argparse.SUPPRESS)
    parser.add_argument("--_fixture-error", default=None, help=argparse.SUPPRESS)
    parser.add_argument("--_phase-sync", action="store_true", help=argparse.SUPPRESS)
    return parser

def _validate_diagnostics_args(
    parser: argparse.ArgumentParser, args: argparse.Namespace
) -> None:
    if args._child_backend and args.trials != 1:
        parser.error("--trials is a parent-only option")
    if not args.isolate and args.trials != 1:
        parser.error("--trials greater than 1 requires process isolation")
    if args.diagnostics and args.trials != 1:
        parser.error("--diagnostics requires --trials 1")
    if not args.diagnostics:
        return
    backend = args._child_backend or args.client
    if backend != "asynchttpclient":
        parser.error("--diagnostics requires --client asynchttpclient")
    if args._child_backend:
        return
    schemes = [args.scheme] if args.scheme else list(args.schemes)
    concurrencies = args.concurrencies or [args.concurrency]
    batch_sizes = args.batch_sizes or [args.batch_size]
    if len(schemes) != 1 or len(concurrencies) != 1 or len(batch_sizes) != 1:
        parser.error(
            "--diagnostics accepts one scheme, concurrency, and batch size; "
            "matrix runs are incompatible"
        )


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


def _certificate_paths(args: argparse.Namespace) -> Tuple[Optional[str], Optional[str], Optional[str]]:
    if args.certfile and args.keyfile and Path(args.certfile).is_file() and Path(args.keyfile).is_file():
        return args.certfile, args.keyfile, None
    openssl = shutil.which("openssl")
    if not openssl:
        return None, None, "HTTPS fixture unavailable: provide --certfile/--keyfile or install openssl"
    directory = Path(tempfile.mkdtemp(prefix="pyohttp-bench-tls-"))
    ca_cert, ca_key = directory / "ca.pem", directory / "ca.key"
    cert, leaf_cert = directory / "cert.pem", directory / "server.pem"
    key, csr, extensions = directory / "key.pem", directory / "server.csr", directory / "server.ext"
    extensions.write_text(
        "basicConstraints=critical,CA:FALSE\n"
        "keyUsage=critical,digitalSignature,keyEncipherment\n"
        "extendedKeyUsage=serverAuth\n"
        "subjectAltName=IP:127.0.0.1\n",
        encoding="ascii",
    )
    commands = (
        [
            openssl, "req", "-x509", "-newkey", "rsa:2048", "-sha256", "-nodes",
            "-days", "1", "-subj", "/CN=pyohttp benchmark CA",
            "-addext", "basicConstraints=critical,CA:TRUE",
            "-addext", "keyUsage=critical,keyCertSign,cRLSign",
            "-keyout", str(ca_key), "-out", str(ca_cert),
        ],
        [
            openssl, "req", "-newkey", "rsa:2048", "-sha256", "-nodes",
            "-subj", "/CN=127.0.0.1", "-keyout", str(key), "-out", str(csr),
        ],
        [
            openssl, "x509", "-req", "-sha256", "-days", "1", "-in", str(csr),
            "-CA", str(ca_cert), "-CAkey", str(ca_key), "-CAcreateserial",
            "-extfile", str(extensions), "-out", str(leaf_cert),
        ],
    )
    try:
        for command in commands:
            subprocess.run(command, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        cert.write_bytes(leaf_cert.read_bytes() + ca_cert.read_bytes())
    except Exception as exc:
        shutil.rmtree(directory, ignore_errors=True)
        return None, None, f"HTTPS fixture certificate generation failed: {type(exc).__name__}"
    return str(cert), str(key), None


def _backend_order_for_block(names: Sequence[str], mode: str, seed: int, block_index: int) -> List[str]:
    ordered = list(names)
    if len(ordered) < 2 or mode == "fixed":
        return ordered
    if mode == "randomized":
        random.Random(seed + 0x9E3779B1 * (block_index + 1)).shuffle(ordered)
        return ordered
    random.Random(seed).shuffle(ordered)
    offset = block_index % len(ordered)
    return ordered[offset:] + ordered[:offset]

_BACKENDS = ("pyohttp", "aiohttp", "httpx", "asynchttpclient")


def _median_field(records: Sequence[Dict[str, Any]], field: str) -> Optional[float]:
    values = [
        float(record[field])
        for record in records
        if isinstance(record.get(field), (int, float))
    ]
    return _percentile(values, .50)


def _median_distribution(
    records: Sequence[Dict[str, Any]], field: str
) -> Dict[str, Optional[float]]:
    return {
        percentile: _percentile(
            [
                float(record[field][percentile])
                for record in records
                if isinstance(record.get(field), dict)
                and isinstance(record[field].get(percentile), (int, float))
            ],
            .50,
        )
        for percentile in ("p50", "p95", "p99", "max")
    }


def _aggregate_trials(records: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    first = records[0]
    statuses = [record.get("status") for record in records]
    return {
        "backend": first["backend"],
        "scheme": first["scheme"],
        "concurrency": first["concurrency"],
        "batch_size": first["batch_size"],
        "trial_count": len(records),
        "trial_indices": [int(record["execution"]["trial"]) for record in records],
        "attempted_requests": sum(int(record.get("total_requests") or 0) for record in records),
        "successful": sum(int(record.get("successful") or 0) for record in records),
        "error_count": sum(int(record.get("error_count") or 0) for record in records),
        "status": (
            "ok"
            if all(status == "ok" for status in statuses)
            else "unsupported"
            if all(status == "unsupported" for status in statuses)
            else "error"
        ),
        "unsupported": all(bool(record.get("unsupported")) for record in records),
        "throughput_requests_per_second": _median_field(
            records, "throughput_requests_per_second"
        ),
        "latency_seconds": _median_distribution(records, "latency_seconds"),
        "queue_delay_seconds": _median_distribution(records, "queue_delay_seconds"),
        "sojourn_seconds": _median_distribution(records, "sojourn_seconds"),
        "elapsed_seconds": _median_field(records, "elapsed_seconds"),
        "cpu_seconds": _median_field(records, "cpu_seconds"),
        "rss_bytes": _median_field(records, "rss_bytes"),
        "aggregation": {
            "method": "median_across_trials",
            "distribution_fields": "median of each trial's reported percentile; percentiles are never summed",
            "total_fields": ["attempted_requests", "successful", "error_count"],
        },
    }


async def _main(args: argparse.Namespace) -> Dict[str, Any]:
    schemes = [args.scheme] if args.scheme else list(args.schemes)
    concurrencies = args.concurrencies or [args.concurrency]
    batch_sizes = args.batch_sizes or [args.batch_size]
    names = _BACKENDS if args.client == "all" else (args.client,)
    results: List[Dict[str, Any]] = []
    aggregates: List[Dict[str, Any]] = []
    server_info: List[Dict[str, Any]] = []
    execution_order: List[Dict[str, Any]] = []
    block_index = 0

    async def run_block(
        scheme: str,
        server: LocalHTTPServer,
        concurrency: int,
        batch_size: int,
        cert: Optional[str],
        key: Optional[str],
        fixture_error: Optional[str],
    ) -> None:
        nonlocal block_index
        cell_records: Dict[str, List[Dict[str, Any]]] = {
            name: [] for name in names
        }
        for trial in range(args.trials):
            order = _backend_order_for_block(
                names,
                args.backend_order,
                args.seed,
                block_index + trial,
            )
            block = {
                "block": block_index,
                "trial": trial,
                "scheme": scheme,
                "concurrency": concurrency,
                "batch_size": batch_size,
                "backend_order": order,
            }
            execution_order.append(block)
            for position, name in enumerate(order):
                await server.quiesce()
                server.reset_counters()
                if args.isolate:
                    result = await _run_isolated_backend(
                        name,
                        args,
                        server,
                        concurrency,
                        batch_size,
                        certfile=cert,
                        keyfile=key,
                        fixture_error=fixture_error,
                    )
                else:
                    result = await _benchmark_backend(
                        name,
                        _load_client(name),
                        args,
                        server,
                        concurrency,
                        batch_size,
                    )
                    if fixture_error:
                        result.update(
                            status="unsupported",
                            unsupported=True,
                            errors=[
                                {
                                    "phase": "fixture",
                                    "type": "https_unavailable",
                                    "message": fixture_error,
                                }
                            ],
                            error_count=1,
                        )
                await server.quiesce()
                pid = result.get("measurement", {}).get("pid")
                result["execution"] = {
                    "block": block_index,
                    "trial": trial,
                    "position": position,
                    "backend_order": order,
                    "mode": args.backend_order,
                    "seed": args.seed,
                    "pid": pid,
                }
                results.append(result)
                cell_records[name].append(result)
        if args.trials > 1:
            aggregates.extend(
                _aggregate_trials(cell_records[name])
                for name in names
            )
        block_index += 1

    for scheme in schemes:
        cert, key, fixture_error = (
            (None, None, None)
            if scheme == "http"
            else _certificate_paths(args)
        )
        if fixture_error:
            server_info.append(
                {
                    "scheme": scheme,
                    "status": "unsupported",
                    "reason": fixture_error,
                    "external": False,
                }
            )
            placeholder = LocalHTTPServer(args.body_size, args.delay, scheme)
            for concurrency in concurrencies:
                for batch_size in batch_sizes:
                    await run_block(
                        scheme,
                        placeholder,
                        concurrency,
                        batch_size,
                        None,
                        None,
                        fixture_error,
                    )
            continue
        server = LocalHTTPServer(args.body_size, args.delay, scheme, cert, key)
        try:
            await server.start()
        except Exception as exc:
            reason = f"HTTPS fixture unavailable: {type(exc).__name__}: {exc}"
            server_info.append(
                {
                    "scheme": scheme,
                    "status": "unsupported",
                    "reason": reason,
                    "external": False,
                }
            )
            continue
        server_info.append(
            {
                "scheme": scheme,
                "status": "ok",
                "url": server.url,
                "protocol": "HTTP/1.1",
                "external": False,
                "tls": scheme == "https",
            }
        )
        try:
            for concurrency in concurrencies:
                for batch_size in batch_sizes:
                    await run_block(
                        scheme,
                        server,
                        concurrency,
                        batch_size,
                        cert,
                        key,
                        None,
                    )
        finally:
            await server.close()
            if cert and cert.startswith(tempfile.gettempdir()):
                shutil.rmtree(Path(cert).parent, ignore_errors=True)
    requests_per_run = args.requests * args.repetitions
    attempted_per_cell = requests_per_run * args.trials
    report = {
        "schema_version": 2,
        "server": server_info,
        "configuration": {
            "client": args.client,
            "schemes": schemes,
            "requests": args.requests,
            "total_requests": requests_per_run,
            "trials": args.trials,
            "attempted_requests_per_backend_cell": attempted_per_cell,
            "attempted_total_requests": (
                attempted_per_cell
                * len(names)
                * len(schemes)
                * len(concurrencies)
                * len(batch_sizes)
            ),
            "concurrencies": concurrencies,
            "batch_sizes": batch_sizes,
            "body_size": args.body_size,
            "delay": args.delay,
            "warmup": args.warmup,
            "repetitions": args.repetitions,
            "connection_capacity": args.connection_capacity,
            "request_capacity": args.request_capacity,
            "backend_order": args.backend_order,
            "seed": args.seed,
            **({"diagnostics": True} if args.diagnostics else {}),
        },
        "execution_order": execution_order,
        "results": results,
    }
    if args.trials > 1:
        report["aggregates"] = aggregates
    return report


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    _validate_diagnostics_args(parser, args)
    report = asyncio.run(_child_main(args) if args._child_backend else _main(args))
    rendered = json.dumps(report, separators=(",", ":"), sort_keys=True)
    if args.output == "-":
        print(rendered)
    else:
        output = Path(args.output)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(rendered + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
