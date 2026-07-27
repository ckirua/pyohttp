from __future__ import annotations

import asyncio
import time
import unittest

import pyohttp


DIAGNOSTICS_AVAILABLE = hasattr(pyohttp.AsyncHTTPClient, "_diagnostic_start")


class LocalDiagnosticServer:
    def __init__(self) -> None:
        self.slow_started = asyncio.Event()
        self.release_slow = asyncio.Event()
        self._server: asyncio.Server | None = None
        self._tasks: set[asyncio.Task[None]] = set()
        self._writers: set[asyncio.StreamWriter] = set()

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)

    @property
    def url(self) -> str:
        assert self._server is not None
        port = self._server.sockets[0].getsockname()[1]
        return f"http://127.0.0.1:{port}"

    async def close(self) -> None:
        self.release_slow.set()
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
        for writer in tuple(self._writers):
            writer.close()
        if self._writers:
            await asyncio.gather(
                *(writer.wait_closed() for writer in tuple(self._writers)),
                return_exceptions=True,
            )
        if self._tasks:
            _, pending = await asyncio.wait(tuple(self._tasks), timeout=1.0)
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)

    async def _handle(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        task = asyncio.current_task()
        assert task is not None
        self._tasks.add(task)
        self._writers.add(writer)
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            target = head.split(b" ", 2)[1]
            if target == b"/slow":
                self.slow_started.set()
                await self.release_slow.wait()
            body = b"diagnostic-body"
            writer.write(
                b"HTTP/1.1 200 OK\r\nContent-Length: "
                + str(len(body)).encode()
                + b"\r\nConnection: close\r\n\r\n"
                + body
            )
            await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            self._tasks.discard(task)
            self._writers.discard(writer)
            writer.close()
            try:
                await writer.wait_closed()
            except ConnectionError:
                pass


@unittest.skipUnless(DIAGNOSTICS_AVAILABLE, "requires Cargo feature diagnostics")
class DiagnosticTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.server = LocalDiagnosticServer()
        await self.server.start()
        self.client = pyohttp.AsyncHTTPClient()

    async def asyncTearDown(self) -> None:
        self.client.close()
        await self.server.close()

    async def diagnostic_get(self, sample_id: int, path: str = "/") -> tuple[int, bytes]:
        python_started_ns = time.perf_counter_ns()
        result = await self.client._diagnostic_get(
            self.server.url + path, sample_id, python_started_ns
        )
        python_resumed_ns = time.perf_counter_ns()
        self.assertTrue(
            self.client._diagnostic_mark_resumed(sample_id, python_resumed_ns)
        )
        return result

    async def test_return_parity_and_exact_timing_sums(self) -> None:
        ordinary = await self.client.get(self.server.url + "/")
        self.client._diagnostic_start()
        diagnostic = await self.diagnostic_get(10)
        self.assertEqual(diagnostic, ordinary)

        drained = self.client._diagnostic_drain()
        self.assertEqual(drained["capacity"], 4096)
        self.assertEqual(drained["pending"], 0)
        self.assertEqual(drained["dropped"], 0)
        self.assertEqual(len(drained["records"]), 1)
        record = drained["records"][0]
        self.assertEqual(record["sample_id"], 10)
        component_sum = (
            record["python_to_tokio_start_ns"]
            + record["rust_request_body_ns"]
            + record["rust_response_build_ns"]
            + record["tokio_to_python_resume_ns"]
        )
        self.assertEqual(record["component_sum_ns"], component_sum)
        self.assertEqual(component_sum, record["total_ns"])
        self.assertEqual(
            record["rust_request_body_ns"] + record["rust_response_build_ns"],
            record["rust_future_ns"],
        )
        self.assertGreaterEqual(record["rust_request_body_instant_ns"], 0)
        self.assertEqual(self.client._diagnostic_drain()["records"], [])

    async def test_capacity_zero_duplicate_and_oldest_eviction(self) -> None:
        with self.assertRaises(ValueError):
            self.client._diagnostic_start(0)

        self.client._diagnostic_start(2)
        started = time.perf_counter_ns()
        first = self.client._diagnostic_get(self.server.url, 20, started)
        with self.assertRaisesRegex(ValueError, "duplicate diagnostic sample id 20"):
            self.client._diagnostic_get(self.server.url, 20, started)
        first_result = await first
        self.assertEqual(first_result, (200, b"diagnostic-body"))
        self.assertTrue(
            self.client._diagnostic_mark_resumed(20, time.perf_counter_ns())
        )

        await self.diagnostic_get(21)
        await self.diagnostic_get(22)
        drained = self.client._diagnostic_drain()
        self.assertEqual(
            [record["sample_id"] for record in drained["records"]], [21, 22]
        )
        self.assertEqual(drained["dropped"], 1)
        self.assertEqual(drained["pending"], 0)

    async def test_drain_drops_unmarked_partial_instead_of_leaking_it(self) -> None:
        self.client._diagnostic_start(1)
        result = await self.client._diagnostic_get(
            self.server.url, 25, time.perf_counter_ns()
        )
        self.assertEqual(result, (200, b"diagnostic-body"))
        drained = self.client._diagnostic_drain()
        self.assertEqual(drained["pending"], 1)
        self.assertEqual(drained["dropped"], 1)
        self.assertEqual(drained["records"], [])
        again = self.client._diagnostic_drain()
        self.assertEqual(again["pending"], 0)
        self.assertEqual(again["dropped"], 0)
        self.assertFalse(
            self.client._diagnostic_mark_resumed(25, time.perf_counter_ns())
        )

    async def test_cancelled_pending_is_removed_and_capacity_is_bounded(self) -> None:
        self.client._diagnostic_start(1)
        pending = self.client._diagnostic_get(
            self.server.url + "/slow", 30, time.perf_counter_ns()
        )
        await asyncio.wait_for(self.server.slow_started.wait(), timeout=1.0)
        with self.assertRaisesRegex(RuntimeError, "capacity is occupied"):
            self.client._diagnostic_get(
                self.server.url, 31, time.perf_counter_ns()
            )

        pending.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await pending
        self.server.release_slow.set()
        await asyncio.sleep(0)
        drained = self.client._diagnostic_drain()
        self.assertIn(drained["pending"], (0, 1))
        self.assertGreaterEqual(drained["dropped"], 1)
        self.assertEqual(drained["records"], [])
        again = self.client._diagnostic_drain()
        self.assertEqual(again["pending"], 0)
        self.assertFalse(
            self.client._diagnostic_mark_resumed(30, time.perf_counter_ns())
        )


if __name__ == "__main__":
    unittest.main()
