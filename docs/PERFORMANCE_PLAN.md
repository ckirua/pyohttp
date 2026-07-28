# Rust HTTP Performance Recovery Plan

Status: planning document written at commit `009e9e6`.

## Objective

Make the Rust HTTP client measurably faster than aiohttp on an identical public URL-only GET workload, without weakening cancellation, connection reuse, body correctness, TLS, proxy, redirect, streaming, WebSocket, or HTTP/2 behavior.

Do not accept a result from a private benchmark hook as a public client win.

## Current verified state

Repository: `github.com/ckirua/pyohttp`

Current pushed commit: `009e9e6 Optimize native Rust HTTP completion paths`

Current production URL-only path:

```text
AsyncHTTPClient.get / AsyncHTTPPool.get
  -> direct_tuple
  -> one Tokio task on pyo3-async-runtimes' global Tokio runtime
  -> Hyper 1.x + hyper-util Tokio transport
  -> body collect
  -> call_soon_threadsafe onto the captured asyncio loop
```

`AsyncHTTPPool.get_many` uses `direct_list` and bounded `FuturesUnordered` scheduling. Rich requests, streams, cookies, redirects, proxies, TLS, HTTP/2, multipart, and WebSockets remain on their existing paths.

Verified after the current commit:

- Release maturin build: passed.
- Rust tests: 20 passed.
- Full Python suite: 54 passed, 4 skipped.
- Direct bridge focused result: approximately 6.9–7.0k requests/second at concurrency 1, around 0.14ms p50.
- Repeated public matrix: aiohttp still wins every tested cell.

Representative repeated public matrix, HTTP/1.1, 1 KiB body, 1ms delay, 4 trials:

| Concurrency | Batch | pyohttp | aiohttp |
|---:|---:|---:|---:|
| 1 | 1 | 688 req/s | 704 req/s |
| 1 | 4 | 1,646 req/s | 2,441 req/s |
| 8 | 1 | 2,524 req/s | 4,594 req/s |
| 8 | 4 | 3,263 req/s | 12,664 req/s |

Diagnostics identified the bridge cost approximately as:

- Python to Tokio start: ~0.6ms.
- Rust/Hyper request and body collection: ~0.3ms.
- Tokio to Python resume: ~0.3ms.

These diagnostics include opt-in instrumentation overhead, but identify the architectural boundary correctly.

## Important conclusion

The current Hyper/Tokio transport cannot safely complete directly on the asyncio loop. Hyper uses Tokio I/O and a Tokio executor; its worker threads are separate from the Python event-loop thread. `call_soon_threadsafe` is therefore required.

The current direct bridge is already the smallest safe incremental bridge:

- one Tokio spawn;
- one cancellation oneshot;
- one asyncio Future;
- one cross-thread loop wakeup;
- captured `contextvars` context;
- explicit done-state race handling.

Further micro-optimizations are unlikely to remove the dominant cost. Do not claim a win from them without the authoritative public matrix.

## Phase 0 — Preserve the control

Before changing transport architecture:

1. Keep commit `009e9e6` as the control point.
2. Record Python version, GIL mode, Rust/Cargo versions, dependency lockfile, CPU, kernel, benchmark arguments, and raw JSON output.
3. Never compare a new result against an undocumented one-off run.
4. Keep the current full test suite green before every transport experiment.

Control commands:

```bash
uv run maturin develop --release --locked
cargo test --locked
.venv/bin/python -m unittest discover -s tests -v
.venv/bin/python benchmarks/benchmark.py \
  --client all \
  --schemes http \
  --requests 1000 \
  --concurrencies 1,8 \
  --batch-sizes 1,4 \
  --body-size 1024 \
  --delay 0.001 \
  --warmup 20 \
  --repetitions 1 \
  --trials 4 \
  --seed 0 \
  --backend-order balanced \
  --output /tmp/pyohttp-control.json
```

For final claims, use at least three fresh-process trials per cell; four is the existing minimum and eight is preferable.

## Phase 1 — Instrument and isolate

Use the existing tools before editing production code:

```bash
.venv/bin/python benchmarks/bridge_compare.py \
  --requests 5000 --warmup 100 --concurrency 1

.venv/bin/python benchmarks/bridge_compare.py \
  --requests 5000 --warmup 100 --concurrency 8

.venv/bin/python benchmarks/lean_get.py \
  --requests 1000 --concurrency 8 --pool-size 8 --body-size 1024
```

With the diagnostics Cargo feature enabled, compare:

- `python_to_tokio_start_ns`;
- `rust_request_body_ns`;
- `rust_response_build_ns`;
- `tokio_to_python_resume_ns`;
- `total_ns`.

Vary one dimension at a time:

- body size: 0, 1 KiB, 64 KiB, 1 MiB;
- delay: 0, 1ms, 10ms;
- concurrency: 1, 8, 32, 64;
- request capacity: 1, 8, 32, 128;
- connection capacity: 1, 8, 32, 128.

Interpretation:

- High Python→Tokio or Tokio→Python time means bridge architecture.
- High Rust request time means transport/body collection.
- High queue delay means harness capacity, not the HTTP client.
- Server connection/request counters distinguish connection reuse from scheduling.

## Phase 2 — Choose the architecture

### Option A: Keep Hyper/Tokio and accept parity

Lowest risk. Continue only if new profiling finds a concrete transport defect. Do not expect this option to beat aiohttp consistently because the cross-runtime handoff remains.

### Option B: Add an opt-in blocking native simple-GET API

Use a dedicated Rust worker/runtime thread or the existing native-pool pattern. Expose only:

- HTTP URL-only GET;
- complete status/body result;
- persistent keep-alive connections;
- bounded worker count;
- explicit close and cancellation behavior.

Run through `asyncio.to_thread` only if measurements show it beats the current bridge. This is not a replacement for `AsyncHTTPClient` because it lacks HTTPS/TLS policy, proxies, redirects, cookies, streaming, HTTP/2, multipart, and WebSockets unless those are implemented separately.

Acceptance requires a clearly named opt-in API and a semantic matrix showing unsupported features instead of silently changing behavior.

### Option C: Build an asyncio-loop-owned Rust transport

This is the only architecture with a credible chance of removing the measured cross-runtime handoff.

Required components:

1. Nonblocking socket ownership compatible with the Python event loop.
2. DNS through the loop or an explicitly owned resolver.
3. HTTP/1.1 state machine in Rust:
   - request serialization;
   - bounded headers;
   - duplicate-header preservation;
   - Content-Length, chunked, no-body, and EOF framing;
   - malformed-input rejection;
   - body limits/backpressure.
4. Rust-owned or carefully retained file descriptors registered with `add_reader`/`add_writer` on Unix.
5. A Future resolved on the same asyncio loop without `call_soon_threadsafe`.
6. Cancellation that unregisters watchers, closes or safely returns connections, and prevents late completion.
7. TLS using rustls over nonblocking I/O, including certificate validation and client certificates.
8. Proxy forwarding and CONNECT tunneling.
9. Connection pool keys covering scheme, authority, proxy, TLS identity, and HTTP mode.
10. Separate compatibility, rich, and streaming paths.
11. A fallback for platforms without selector `add_reader` support, or an explicit supported-platform boundary.

Implement this behind an opt-in experimental API first. Do not replace the existing client until the semantic and performance gates pass.

Expected risk: high. A parser, TLS adapter, pool, and cancellation model are required. A partial implementation must not be presented as a completed HTTP client.

## Phase 3 — Optimization acceptance gates

A candidate is accepted only when all are true:

1. Same benchmark URL, body, delay, concurrency, capacity, and body-consumption behavior.
2. At least four fresh-process trials with balanced backend order.
3. Zero request errors and zero server errors.
4. Status and complete body validation passes for every request.
5. Cancellation followed by a successful request passes.
6. Pool ordering, bounds, lowest-index failure, and pre-I/O URL validation pass.
7. Rich redirects, TLS, proxies, cookies, streaming, HTTP/2, and WebSocket tests remain green.
8. Median throughput beats aiohttp in at least the target cells and does not materially regress p95/p99.
9. Connection reuse and resource cleanup are verified.
10. Raw benchmark JSON is retained with the commit.

A single fast bridge microbenchmark is not sufficient evidence.

## Phase 4 — Commit and rollback

Commit only a measured improvement with:

- implementation;
- focused regression tests;
- benchmark command;
- raw result path or archived result;
- known unsupported-feature boundaries;
- rollback commit identified.

If a candidate fails any gate, revert it and keep the control commit unchanged.

## Next concrete action

Start with Option C as a design/prototype branch only if the goal remains “faster than aiohttp.” Do not modify the existing rich client first. Prototype one Unix HTTP/1.1 warm-connection GET with a same-loop Future, benchmark it against the current direct bridge and aiohttp, then decide whether the additional parser/TLS/proxy/pool work is justified.
