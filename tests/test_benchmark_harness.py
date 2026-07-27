from __future__ import annotations

import argparse
import asyncio
import importlib.util
import sys
import time
from pathlib import Path
from typing import Any
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import patch


_BENCHMARK_PATH = Path(__file__).parents[1] / "benchmarks" / "benchmark.py"
_SPEC = importlib.util.spec_from_file_location("pyohttp_benchmark_harness", _BENCHMARK_PATH)
assert _SPEC is not None and _SPEC.loader is not None
benchmark = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = benchmark
_SPEC.loader.exec_module(benchmark)


def _fake_result(backend: str, pid: int, trial_value: float) -> dict[str, Any]:
    distribution = {
        "p50": trial_value,
        "p95": trial_value + 1.0,
        "p99": trial_value + 2.0,
        "max": trial_value + 3.0,
    }
    return {
        "backend": backend,
        "scheme": "http",
        "status": "ok",
        "unsupported": False,
        "requests": 1,
        "total_requests": 1,
        "concurrency": 1,
        "batch_size": 1,
        "successful": 1,
        "response_bytes": 1,
        "error_count": 0,
        "errors": [],
        "throughput_requests_per_second": trial_value,
        "latency_seconds": dict(distribution),
        "queue_delay_seconds": dict(distribution),
        "sojourn_seconds": dict(distribution),
        "elapsed_seconds": trial_value,
        "cpu_seconds": trial_value,
        "rss_bytes": trial_value * 1000,
        "measurement": {"scope": "backend-run", "isolated": True, "pid": pid},
    }


class ParentTrialTests(IsolatedAsyncioTestCase):
    async def test_two_backends_have_balanced_fresh_process_trials(self) -> None:
        args = benchmark._parser().parse_args(
            [
                "--client",
                "all",
                "--trials",
                "8",
                "--requests",
                "1",
                "--warmup",
                "0",
                "--repetitions",
                "1",
                "--concurrency",
                "1",
                "--batch-size",
                "1",
                "--seed",
                "19",
            ]
        )
        next_pid = 4000

        async def fake_isolated(
            backend: str,
            args: argparse.Namespace,
            server: Any,
            concurrency: int,
            batch_size: int,
            **kwargs: Any,
        ) -> dict[str, Any]:
            nonlocal next_pid
            next_pid += 1
            result = _fake_result(backend, next_pid, float(next_pid - 4000))
            result["error_count"] = int(next_pid % 4 == 0)
            return result

        with (
            patch.object(benchmark, "_BACKENDS", ("fake-a", "fake-b")),
            patch.object(benchmark, "_run_isolated_backend", fake_isolated),
        ):
            report = await benchmark._main(args)

        orders = [tuple(entry["backend_order"]) for entry in report["execution_order"]]
        self.assertEqual(orders.count(("fake-a", "fake-b")), 4)
        self.assertEqual(orders.count(("fake-b", "fake-a")), 4)
        self.assertEqual(len(report["results"]), 16)
        pids = [result["measurement"]["pid"] for result in report["results"]]
        self.assertEqual(len(set(pids)), 16)
        self.assertTrue(all(result["execution"]["pid"] in pids for result in report["results"]))
        for backend in ("fake-a", "fake-b"):
            trials = [
                result["execution"]["trial"]
                for result in report["results"]
                if result["backend"] == backend
            ]
            self.assertEqual(sorted(trials), list(range(8)))
        self.assertEqual(report["configuration"]["trials"], 8)
        self.assertEqual(report["configuration"]["attempted_total_requests"], 16)
        self.assertEqual(len(report["aggregates"]), 2)
        aggregates = {
            aggregate["backend"]: aggregate for aggregate in report["aggregates"]
        }
        for backend, aggregate in aggregates.items():
            raw = [
                result for result in report["results"]
                if result["backend"] == backend
            ]
            middle = sorted(
                result["throughput_requests_per_second"] for result in raw
            )
            expected_throughput = (middle[3] + middle[4]) / 2
            self.assertEqual(aggregate["trial_count"], 8)
            self.assertEqual(aggregate["attempted_requests"], 8)
            self.assertEqual(
                aggregate["successful"],
                sum(result["successful"] for result in raw),
            )
            self.assertEqual(
                aggregate["error_count"],
                sum(result["error_count"] for result in raw),
            )
            self.assertEqual(
                aggregate["throughput_requests_per_second"],
                expected_throughput,
            )
            self.assertEqual(
                aggregate["latency_seconds"]["p99"],
                expected_throughput + 2.0,
            )
            self.assertEqual(
                aggregate["queue_delay_seconds"]["p95"],
                expected_throughput + 1.0,
            )
            self.assertEqual(
                aggregate["sojourn_seconds"]["max"],
                expected_throughput + 3.0,
            )
            self.assertEqual(aggregate["cpu_seconds"], expected_throughput)
            self.assertEqual(aggregate["rss_bytes"], expected_throughput * 1000)
            self.assertIn(
                "never summed",
                aggregate["aggregation"]["distribution_fields"],
            )

    async def test_default_trial_keeps_flat_results_without_aggregate_records(self) -> None:
        args = benchmark._parser().parse_args(
            ["--client", "pyohttp", "--requests", "1", "--warmup", "0", "--repetitions", "1"]
        )

        async def fake_isolated(*unused: Any, **kwargs: Any) -> dict[str, Any]:
            return _fake_result("pyohttp", 9001, 1.0)

        with patch.object(benchmark, "_run_isolated_backend", fake_isolated):
            report = await benchmark._main(args)

        self.assertEqual(report["schema_version"], 2)
        self.assertEqual(report["configuration"]["trials"], 1)
        self.assertEqual(report["configuration"]["total_requests"], 1)
        self.assertEqual(len(report["results"]), 1)
        self.assertNotIn("aggregates", report)
        self.assertIn("repetitions", report["configuration"])
        self.assertIn("throughput_requests_per_second", report["results"][0])


class FixtureAndWorkloadTests(IsolatedAsyncioTestCase):
    async def test_blocked_handler_quiesces_before_counter_reset(self) -> None:
        server = benchmark.LocalHTTPServer(body_size=8, delay=60.0)
        await server.start()
        reader, writer = await asyncio.open_connection(server.host, server.port)
        del reader
        writer.write(b"GET /payload HTTP/1.1\r\nHost: fixture\r\n\r\n")
        await writer.drain()
        async with asyncio.timeout(2.0):
            while server.counters()["requests"] != 1:
                await asyncio.sleep(0)
        with self.assertRaises(RuntimeError):
            server.reset_counters()

        await server.quiesce()
        counters = server.counters()
        self.assertEqual(counters["active_connections"], 0)
        self.assertTrue(all(value >= 0 for value in counters.values()))
        self.assertFalse(server._handler_tasks)
        self.assertFalse(server._writers)
        server.reset_counters()
        self.assertTrue(all(value == 0 for value in server.counters().values()))
        writer.close()
        await writer.wait_closed()
        await server.close()

    async def test_huge_request_count_has_only_capacity_bounded_tasks(self) -> None:
        release = asyncio.Event()
        three_started = asyncio.Event()
        started = 0

        async def blocked_fetch(url: str) -> tuple[int, bytes]:
            nonlocal started
            del url
            started += 1
            if started == 3:
                three_started.set()
            await release.wait()
            return 200, b"x"

        collector = benchmark.ResultCollector(b"x")
        baseline = len(asyncio.all_tasks())
        workload = asyncio.create_task(
            benchmark._run_workload(
                blocked_fetch,
                "http://fixture/",
                10**12,
                10**12,
                8,
                3,
                collector,
                "timed",
            )
        )
        await asyncio.wait_for(three_started.wait(), 2.0)
        self.assertLessEqual(len(asyncio.all_tasks()) - baseline, 6)
        workload.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await workload

    async def test_collector_validation_time_is_in_service_and_sojourn(self) -> None:
        class DelayedCollector(benchmark.ResultCollector):
            def response(self, *args: Any, **kwargs: Any) -> None:
                time.sleep(0.025)
                super().response(*args, **kwargs)

        async def fetch(url: str) -> tuple[int, bytes]:
            del url
            return 200, b"validated"

        collector = DelayedCollector(b"validated")
        await benchmark._run_workload(
            fetch,
            "http://fixture/",
            1,
            1,
            1,
            1,
            collector,
            "timed",
        )
        self.assertEqual(collector.successful, 1)
        self.assertGreaterEqual(collector.service_latencies[0], 0.02)
        self.assertGreaterEqual(collector.sojourn_times[0], 0.02)
        self.assertGreaterEqual(collector.sojourn_times[0], collector.service_latencies[0])


class ArgumentValidationTests(TestCase):
    def test_diagnostics_reject_multiple_trials(self) -> None:
        parser = benchmark._parser()
        args = parser.parse_args(
            ["--client", "asynchttpclient", "--diagnostics", "--trials", "2"]
        )
        with self.assertRaises(SystemExit):
            benchmark._validate_diagnostics_args(parser, args)
