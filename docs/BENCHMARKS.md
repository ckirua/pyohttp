# Local benchmark results

These measurements are a reproducible loopback comparison, not a claim about
performance against external services or every workload.

## Latest run

- Date: 2026-07-28
- Host: Linux x86_64, Intel Core Ultra 7 265
- Protocol: HTTP/1.1 over loopback
- Response body: 1,024 bytes
- Fixture delay: 1 ms
- Per cell: 1,000 requests × 3 repetitions × 4 fresh-process trials
- Execution order: balanced across backends
- Total timed attempts: 192,000; errors: 0

```console
uv run --extra benchmark python benchmarks/benchmark.py \
  --client all --schemes http --requests 1000 \
  --concurrencies 1,8 --batch-sizes 1,4 \
  --body-size 1024 --delay 0.001 --warmup 20 \
  --trials 4 --backend-order balanced \
  --output /tmp/pyohttp-benchmark.json
```

Throughput is requests per second. Latencies are client-call time through
complete response-body receipt and validation. Each displayed value is the
median aggregate across the four isolated trials.

| Concurrency | Batch | Backend | req/s | p50 ms | p95 ms | p99 ms | RSS MiB |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | pyohttp | 434.9 | 2.22 | 2.67 | 4.04 | 37.7 |
| 1 | 1 | aiohttp | 729.2 | 1.28 | 1.60 | 2.17 | 49.4 |
| 1 | 1 | httpx | 546.6 | 1.73 | 2.06 | 2.95 | 61.2 |
| 1 | 1 | asynchttpclient | 443.3 | 2.18 | 3.19 | 4.64 | 37.9 |
| 1 | 4 | pyohttp | 848.3 | 4.18 | 5.46 | 6.84 | 39.7 |
| 1 | 4 | aiohttp | 2,570.1 | 1.39 | 1.75 | 2.23 | 49.0 |
| 1 | 4 | httpx | 1,130.9 | 3.16 | 3.49 | 4.13 | 61.5 |
| 1 | 4 | asynchttpclient | 825.0 | 4.29 | 5.72 | 7.29 | 39.5 |
| 8 | 1 | pyohttp | 1,031.6 | 7.01 | 12.42 | 15.82 | 40.7 |
| 8 | 1 | aiohttp | 4,479.0 | 1.49 | 1.79 | 2.13 | 49.2 |
| 8 | 1 | httpx | 1,869.6 | 3.54 | 5.57 | 7.70 | 61.5 |
| 8 | 1 | asynchttpclient | 1,064.3 | 6.87 | 11.86 | 14.98 | 40.9 |
| 8 | 4 | pyohttp | 1,027.6 | 21.03 | 38.91 | 49.79 | 42.5 |
| 8 | 4 | aiohttp | 12,524.3 | 1.89 | 2.29 | 3.39 | 49.4 |
| 8 | 4 | httpx | 1,043.0 | 15.06 | 37.73 | 52.33 | 62.4 |
| 8 | 4 | asynchttpclient | 1,028.1 | 20.35 | 38.84 | 50.40 | 42.5 |

In this workload, aiohttp has the highest throughput and lowest latency in all
four cells. pyohttp uses less RSS than aiohttp and httpx, performs close to
asynchttpclient, and does not yet scale comparably to aiohttp as concurrency and
batch width increase. Results can change with the Python build, operating
system, allocator, TLS, HTTP/2, response sizes, and real network behavior.
