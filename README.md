# pyohttp

`pyohttp` is an asynchronous HTTP, HTTPS, and WebSocket client backed by Rust,
Hyper, Tokio, rustls, and PyO3. It provides compatibility tuple calls,
complete rich responses, incremental response streaming, persistent clients and
pools, explicit proxy and cookie policy, multipart bodies, verified TLS, and
WebSockets.

> **Alpha status:** pyohttp 0.1 is an early release for CPython 3.14. APIs may
> change before a stable release. Published wheels target Linux x86_64 and
> aarch64, macOS x86_64 and arm64, and Windows x64.

## Install

```console
python -m pip install pyohttp
```

On a supported platform, pip installs a prebuilt wheel; Rust is not required to
use that wheel.

## Quick start

This complete example starts a temporary HTTP server on loopback and makes no
external network request:

```python
import asyncio

import pyohttp


async def serve(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
) -> None:
    await reader.readuntil(b"\r\n\r\n")
    writer.write(
        b"HTTP/1.1 200 OK\r\n"
        b"Content-Length: 5\r\n"
        b"Connection: close\r\n\r\n"
        b"hello"
    )
    await writer.drain()
    writer.close()
    await writer.wait_closed()


async def main() -> None:
    server = await asyncio.start_server(serve, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    try:
        status, body = await pyohttp.get(f"http://127.0.0.1:{port}/")
        print(status, body)
    finally:
        server.close()
        await server.wait_closed()


asyncio.run(main())
```

## Build from source

Source builds require Python 3.14+, Rust with Cargo, and a native build
toolchain. From a checkout, create an environment and install the development
extra:

```console
python3.14 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
```

The editable install invokes maturin and builds the native extension. Rebuild
after Rust changes with:

```console
python -m maturin develop --release --locked
```

The shipped [`pyohttp/_pyohttp.pyi`](pyohttp/_pyohttp.pyi) is the
authoritative public typing surface.

## Public API signatures

The declarations below mirror `pyohttp/_pyohttp.pyi`. `HeaderInput` accepts either a
mapping or an ordered sequence; use the sequence form when duplicate request
headers matter. `RawHeaders` is a tuple of parsed header-name/value byte pairs.
It preserves duplicate field values and the raw value bytes exposed after
protocol parsing, but does not promise original global wire ordering, name
casing, or whitespace.

```python
from collections.abc import AsyncIterator, Mapping, Sequence
from typing import Any, Awaitable, Coroutine, TypeAlias

HeaderInput: TypeAlias = Mapping[str, str] | Sequence[tuple[str, str]]
RawHeaders: TypeAlias = tuple[tuple[bytes, bytes], ...]

class TLSConfig:
    def __init__(
        self,
        *,
        ca_pem: bytes | None = ...,
        client_cert_pem: bytes | None = ...,
        client_key_pem: bytes | None = ...,
        use_native_roots: bool = ...,
    ) -> None: ...

class MultipartPart:
    def __init__(
        self,
        content: bytes | str,
        *,
        filename: str | None = ...,
        content_type: str | None = ...,
        headers: HeaderInput | None = ...,
    ) -> None: ...
    @property
    def content(self) -> bytes | str: ...
    @property
    def filename(self) -> str | None: ...
    @property
    def content_type(self) -> str | None: ...
    @property
    def header_items(self) -> tuple[tuple[str, str], ...]: ...

class Multipart:
    def __init__(
        self,
        parts: Sequence[tuple[str, MultipartPart | bytes | str]],
        *,
        boundary: str | None = ...,
    ) -> None: ...
    @property
    def parts(self) -> tuple[tuple[str, MultipartPart], ...]: ...
    @property
    def boundary(self) -> str: ...
    @property
    def content_type(self) -> str: ...

class Request:
    def __init__(
        self,
        method: str,
        url: str,
        headers: HeaderInput | None = ...,
        params: Mapping[str, str] | None = ...,
        content: bytes | str | None = ...,
        json: Any = ...,
        timeout: float | None = ...,
        follow_redirects: bool = ...,
        proxy: str | None = ...,
        multipart: Multipart | None = ...,
    ) -> None: ...
    @property
    def method(self) -> str: ...
    @property
    def url(self) -> str: ...
    @property
    def headers(self) -> dict[str, str]: ...
    @property
    def header_items(self) -> tuple[tuple[str, str], ...]: ...
    @property
    def params(self) -> dict[str, str]: ...
    @property
    def content(self) -> bytes | str | None: ...
    @property
    def json(self) -> Any: ...
    @property
    def timeout(self) -> float | None: ...
    @property
    def follow_redirects(self) -> bool: ...
    @property
    def proxy(self) -> str | None: ...
    @property
    def multipart(self) -> Multipart | None: ...

class Response:
    status: int
    headers: dict[str, str]
    content: bytes
    url: str
    raw_headers: RawHeaders
    http_version: str
    @property
    def body(self) -> bytes: ...

class StreamResponse(AsyncIterator[bytes]):
    status: int
    headers: dict[str, str]
    url: str
    raw_headers: RawHeaders
    http_version: str
    def __aiter__(self) -> AsyncIterator[bytes]: ...
    def __anext__(self) -> Awaitable[bytes]: ...
    async def aclose(self) -> None: ...
    async def __aenter__(self) -> "StreamResponse": ...
    async def __aexit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> None: ...

class CookieJar:
    def __init__(self) -> None: ...
    def set_cookie(self, header: str, url: str) -> None: ...
    def cookie_header(self, url: str) -> str | None: ...
    def cookies(self, url: str) -> tuple[tuple[str, str], ...]: ...
    def clear(self) -> None: ...
    def len(self) -> int: ...

class WebSocket(AsyncIterator[str | bytes]):
    @property
    def url(self) -> str: ...
    @property
    def subprotocol(self) -> str | None: ...
    @property
    def response_headers(self) -> dict[str, str]: ...
    @property
    def raw_response_headers(self) -> RawHeaders: ...
    @property
    def closed(self) -> bool: ...
    async def recv(self) -> str | bytes | None: ...
    async def send_text(self, text: str) -> None: ...
    async def send_bytes(self, data: bytes) -> None: ...
    async def ping(self, payload: bytes | None = ...) -> None: ...
    async def close(self, code: int | None = ..., reason: str | None = ...) -> None: ...
    async def aclose(self, code: int | None = ..., reason: str | None = ...) -> None: ...
    def __aiter__(self) -> "WebSocket": ...
    def __anext__(self) -> Awaitable[str | bytes]: ...
    async def __aenter__(self) -> "WebSocket": ...
    async def __aexit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> None: ...

def get(
    url: str,
    *,
    tls: TLSConfig | None = ...,
    http2: bool = ...,
) -> Coroutine[Any, Any, tuple[int, bytes]]: ...

def request(
    req: Request,
    *,
    tls: TLSConfig | None = ...,
    http2: bool = ...,
    cookie_jar: CookieJar | None = ...,
) -> Coroutine[Any, Any, Response]: ...

def stream(
    url: str,
    *,
    tls: TLSConfig | None = ...,
    http2: bool = ...,
) -> Coroutine[Any, Any, StreamResponse]: ...

def stream_request(
    req: Request,
    *,
    tls: TLSConfig | None = ...,
    http2: bool = ...,
    cookie_jar: CookieJar | None = ...,
) -> Coroutine[Any, Any, StreamResponse]: ...

def websocket(
    url: str,
    *,
    headers: HeaderInput | None = ...,
    subprotocols: Sequence[str] = ...,
    timeout: float | None = ...,
    tls: TLSConfig | None = ...,
    proxy: str | None = ...,
    cookie_jar: CookieJar | None = ...,
) -> Coroutine[Any, Any, WebSocket]: ...

class AsyncHTTPClient:
    def __init__(
        self,
        *,
        tls: TLSConfig | None = ...,
        http2: bool = ...,
        cookie_jar: CookieJar | None = ...,
    ) -> None: ...
    @property
    def closed(self) -> bool: ...
    @property
    def cookie_jar(self) -> CookieJar | None: ...
    async def get(self, url: str) -> tuple[int, bytes]: ...
    async def request(self, req: Request) -> Response: ...
    async def stream(self, url: str) -> StreamResponse: ...
    async def stream_request(self, req: Request) -> StreamResponse: ...
    async def websocket(
        self,
        url: str,
        *,
        headers: HeaderInput | None = ...,
        subprotocols: Sequence[str] = ...,
        timeout: float | None = ...,
        proxy: str | None = ...,
    ) -> WebSocket: ...
    def close(self) -> None: ...

class AsyncHTTPPool:
    def __init__(
        self,
        size: int,
        *,
        tls: TLSConfig | None = ...,
        http2: bool = ...,
        cookie_jar: CookieJar | None = ...,
    ) -> None: ...
    @property
    def size(self) -> int: ...
    @property
    def closed(self) -> bool: ...
    @property
    def cookie_jar(self) -> CookieJar | None: ...
    async def get(self, url: str) -> tuple[int, bytes]: ...
    async def get_many(self, urls: Sequence[str]) -> list[tuple[int, bytes]]: ...
    async def request(self, req: Request) -> Response: ...
    async def request_many(self, requests: Sequence[Request]) -> list[Response]: ...
    async def stream(self, url: str) -> StreamResponse: ...
    async def stream_request(self, req: Request) -> StreamResponse: ...
    async def websocket(
        self,
        url: str,
        *,
        headers: HeaderInput | None = ...,
        subprotocols: Sequence[str] = ...,
        timeout: float | None = ...,
        proxy: str | None = ...,
    ) -> WebSocket: ...
    def close(self) -> None: ...
```

The ellipses are typing-stub default markers. Runtime defaults are native roots
enabled, HTTP/2 disabled, redirects enabled for `Request`, no timeout, no
proxy, no cookie jar, no request body, and an empty WebSocket subprotocol list.

## Complete requests and response metadata

`get`, `AsyncHTTPClient.get`, `AsyncHTTPPool.get`, and `AsyncHTTPPool.get_many` retain
the compatibility `(status, body)` result. `get_many` returns results in input
order. The rich `request` methods return a `Response`; `content` is its complete
byte body and `body` is an alias.

```python
import asyncio
from pyohttp import AsyncHTTPClient, Request

async def main() -> None:
    client = AsyncHTTPClient()
    try:
        response = await client.request(
            Request(
                "POST",
                "http://127.0.0.1:8000/search",
                headers=(("X-Trace", "first"), ("X-Trace", "second")),
                params={"q": "local"},
                json={"enabled": True},
                timeout=5.0,
                follow_redirects=True,
            )
        )
        print(response.status, response.content)
        print(response.url, response.http_version)
        print(response.headers, response.raw_headers)
    finally:
        client.close()

asyncio.run(main())
```

`Request.header_items` preserves the ordered string pairs supplied by the
caller, including duplicates. `Request.headers`, `Response.headers`, and
`StreamResponse.headers` are lowercase, comma-folded `dict[str, str]` views.
They are convenient but not lossless. `Response.raw_headers` and
`StreamResponse.raw_headers` preserve duplicate field values and the value bytes
exposed after Hyper/http protocol parsing; use them for fields such as repeated
`Set-Cookie`. They do not promise original global wire ordering, name casing, or
whitespace. In particular, `StreamResponse.headers` is a dictionary, **not** the
raw tuple.

`Response.url` is the final URL after followed redirects, and
`Response.http_version` reports the protocol actually used (`"HTTP/1.1"` or
`"HTTP/2"`). Rich streaming exposes the same `url`, `http_version`, folded
`headers`, and parsed `raw_headers` metadata.

A `Request` accepts `content`, `json`, or `multipart`, but these body forms are
mutually exclusive. String content is UTF-8 encoded. Request construction
validates methods, URLs, headers, timeout values, body conflicts, multipart,
and proxy configuration before I/O. `timeout` is in seconds; `None` means no
deadline, invalid values raise `ValueError`, and an elapsed operation raises
`TimeoutError`.

`follow_redirects=True` follows relative or absolute redirects and returns the
terminal response. With `False`, the redirect response is returned unchanged.
Proxy selection remains explicit across redirect hops, and HTTPS redirects do
not bypass certificate or hostname verification.

## Rich response streaming

`stream_request(req, ...)`, `AsyncHTTPClient.stream_request(req)`, and
`AsyncHTTPPool.stream_request(req)` apply the rich request's method, headers,
parameters, buffered body, timeout, redirect, proxy, and cookie policy, then
expose the final response body incrementally. Redirects are resolved before the
returned stream is exposed. `stream(url, ...)` and the corresponding client and
pool methods remain URL-only GET shorthands with their original no-redirect
behavior.

```python
import asyncio
from pyohttp import Request, stream_request

async def main() -> None:
    response = await stream_request(
        Request("GET", "http://127.0.0.1:8000/events", timeout=5.0)
    )
    async with response:
        print(response.status, response.url, response.http_version)
        async for chunk in response:
            print(len(chunk))

asyncio.run(main())
```

Each non-empty iteration value is `bytes`. `StreamResponse.aclose()` is
idempotent. Always exhaust the iterator, use `async with`, or call `aclose()` in
a `finally` block so its connection can be released. There is no complete-body
attribute on a stream. Request bodies, including multipart bodies, are
buffered; pyohttp does not claim upload streaming.

## Persistent clients and pools

`AsyncHTTPClient` retains its TLS, HTTP/2, and optional cookie configuration and
reuses connections. `AsyncHTTPPool(size)` additionally retains up to `size` idle
connections per host. Batch methods validate inputs before starting work and
preserve input order. Awaitables can be cancelled.

`close()` is synchronous. It marks the client or pool closed, and subsequent
operations raise `RuntimeError`; already returned streams and WebSockets own
the state needed to finish or close. Inspect `closed`, `size`, and `cookie_jar`
through their typed properties.

## Verified TLS and HTTP/2

Absolute `http://` and `https://` URLs are supported by module calls,
`AsyncHTTPClient`, and `AsyncHTTPPool`. HTTPS uses rustls with certificate and
hostname verification always enabled. There is no insecure mode, downgrade, or
silent HTTP fallback.

`TLSConfig()` uses native system trust roots. A private CA and mutual TLS can be
configured explicitly:

```python
from pathlib import Path
from pyohttp import AsyncHTTPClient, TLSConfig

private_ca = Path("ca.pem").read_bytes()
tls = TLSConfig(
    ca_pem=private_ca,
    client_cert_pem=Path("client.pem").read_bytes(),
    client_key_pem=Path("client.key").read_bytes(),
    use_native_roots=False,
)
client = AsyncHTTPClient(tls=tls, http2=True)
```

With `use_native_roots=True`, valid certificates in `ca_pem` are additive to
system trust. With `False`, at least one valid custom CA is required. A client
certificate and private key must be supplied together, must parse, and must
match; credential bytes are not exposed through getters or representations.
The same verified TLS configuration is used for HTTPS origins, `wss`, and
HTTPS proxy connections.

`http2=True` offers `h2` and HTTP/1.1 through TLS ALPN. An HTTPS server that
selects `h2` produces `http_version == "HTTP/2"`; a server that only selects
HTTP/1.1 falls back safely and reports `"HTTP/1.1"`. Cleartext HTTP remains
HTTP/1.1 even when the option is enabled. h2c is not implemented or claimed.

## HTTP and HTTPS proxies

Set `Request.proxy` to an absolute `http://` or `https://` proxy URL containing
a host and optional port. Paths, queries, and fragments are rejected. HTTP
origins use proxy absolute-form requests; HTTPS origins use `CONNECT` and then
a verified origin TLS session. HTTP and HTTPS origins work through either
anonymous HTTP or verified HTTPS proxies. A requested proxy that is
unreachable, rejects authentication, or rejects a tunnel fails the operation;
pyohttp never retries the origin directly.

Basic proxy credentials may be encoded as percent-escaped userinfo only in an
HTTPS proxy URL, for example `https://user:p%40ss@proxy.example:8443`. They are
rejected on plaintext HTTP proxies. pyohttp decodes the userinfo and sends the
resulting `Proxy-Authorization: Basic ...` only to the proxy; it is removed
before forwarding or tunnelling to the origin. Proxy credentials are not
included in debug output.

Module-level `request` and `stream_request` take proxy policy from `Request`.
Clients and pools cache transports by the complete proxy identity. WebSockets
accept their explicit `proxy=` argument and establish a CONNECT tunnel; the
same no-direct-fallback and safe credential rules apply.

## Opt-in cookies

Cookies are never global or implicit. Create a `CookieJar` and pass it through
`cookie_jar=` to module `request`, `stream_request`, or `websocket`, or retain it
in `AsyncHTTPClient`/`AsyncHTTPPool`:

```python
from pyohttp import AsyncHTTPClient, CookieJar

jar = CookieJar()
jar.set_cookie("manual=value; Path=/", "https://example.test/")
client = AsyncHTTPClient(cookie_jar=jar)
try:
    print(client.cookie_jar is jar)
    print(jar.cookie_header("https://example.test/"))
    print(jar.cookies("https://example.test/"), jar.len())
    jar.clear()
finally:
    client.close()
```

The jar injects matching cookies unless the request supplies an explicit
`Cookie` header. It ingests raw `Set-Cookie` fields from every response hop
before following a redirect, so cookies set by one hop are available to the
next. WebSocket handshakes likewise send matching cookies and ingest handshake
cookies. `cookie_header(url)` returns the wire value or `None`; `cookies(url)`
returns matching name/value pairs. Only operations given that jar can read or
mutate it.

## Buffered multipart/form-data

`MultipartPart` stores immutable byte or string content plus optional filename,
content type, and ordered custom part headers. Plain `bytes` or `str` values in
`Multipart(parts)` are normalized to parts. `Multipart` exposes immutable
`parts`, a generated or caller-supplied `boundary`, and the corresponding
`content_type`.

```python
from pyohttp import Multipart, MultipartPart, Request

form = Multipart(
    (
        ("description", "local fixture"),
        (
            "upload",
            MultipartPart(
                b"\x00payload",
                filename="data.bin",
                content_type="application/octet-stream",
                headers=(("X-Part", "one"), ("X-Part", "two")),
            ),
        ),
    ),
    boundary="ExampleBoundary",
)
request = Request("POST", "http://127.0.0.1:8000/upload", multipart=form)
```

Encoding is deterministic for an explicit boundary and preserves part order
and duplicate part headers. Multipart is mutually exclusive with `content` and
`json`. It is fully buffered and has no filesystem-upload or upload-streaming
API.

## WebSockets

`websocket()` and the client/pool factories support `ws://` and verified
`wss://`. They accept ordered custom headers, ordered subprotocol offers, a
handshake timeout, explicit TLS, explicit proxy, and an opt-in cookie jar.
Protocol-controlled handshake headers cannot be overridden by custom headers.

A connected `WebSocket` exposes its URL, selected subprotocol, folded response
headers, parsed raw response header byte pairs (including duplicates), and
`closed` state. `send_text` and `send_bytes` preserve message type; `recv()`
returns `str`, `bytes`, or
`None` after a clean close. The async iterator yields text and binary messages
and ends on close. `ping()` accepts an optional byte payload. `close()` and
`aclose()` accept an optional close code and reason and are idempotent, and the
object is an async context manager:

```python
import asyncio
from pyohttp import websocket

async def main() -> None:
    async with await websocket(
        "ws://127.0.0.1:8000/socket",
        subprotocols=("chat",),
        timeout=5.0,
    ) as socket:
        await socket.send_text("hello")
        reply = await socket.recv()
        await socket.ping(b"health")
        print(reply, socket.subprotocol, socket.response_headers)

asyncio.run(main())
```

Both `ws` and `wss` can use an explicit HTTP or HTTPS CONNECT proxy. Proxy
failure never falls back to a direct WebSocket connection. `wss` and HTTPS
proxy hops use verified TLS and accept private trust through `TLSConfig`.

## Local examples

The examples use deterministic loopback fixtures and do not contact external
services:

```console
python examples/basic_usage.py --paths /a /b
python examples/basic_usage.py --help
python examples/advanced_usage.py
python examples/advanced_usage.py --help
python examples/compare_clients.py --backend all --paths /a /b
python examples/compare_clients.py --help
python examples/pool_batch.py --pool-size 4
python examples/stream_response.py
python examples/websocket_echo.py --message "hello"
```

[`examples/basic_usage.py`](examples/basic_usage.py) covers compatibility
calls, rich response metadata, and rich streaming.
[`examples/advanced_usage.py`](examples/advanced_usage.py) covers ordered
headers, final redirect URLs, redirect cookies, multipart encoding, and rich
streaming. [`examples/compare_clients.py`](examples/compare_clients.py)
compares complete-body loopback HTTP calls with optional aiohttp and httpx; it
is a usage comparison, not evidence of general performance.
[`examples/pool_batch.py`](examples/pool_batch.py) is a focused ordered batch
example using `AsyncHTTPPool.get_many()`.
[`examples/stream_response.py`](examples/stream_response.py) consumes a
deliberately chunked response incrementally.
[`examples/websocket_echo.py`](examples/websocket_echo.py) starts a local echo
server and demonstrates text, binary, ping, subprotocol, metadata, and closure.
The WebSocket example requires the `dev` extra.

## Local integration tests

With the development extra installed as described above, ensure `openssl` is on
`PATH` so the TLS tests can generate local certificates, then run:

```console
python -m unittest discover -s tests -v
```

The suite uses loopback fixtures and covers the HTTP API, proxies, verified TLS
and HTTP/2, WebSockets, diagnostics, and the benchmark harness.

## Isolated local benchmark

[`benchmarks/benchmark.py`](benchmarks/benchmark.py) runs deterministic local
HTTP/1.1 and HTTPS fixtures. The latest measured matrix and its limitations are
recorded in [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md).
Optional comparison clients can be installed with:

```console
python -m pip install -e ".[benchmark]"
python benchmarks/benchmark.py --client all --schemes http,https \
  --requests 100 --concurrencies 1,8 --batch-sizes 1,4 \
  --body-size 1024 --delay 0.001 --warmup 5 --repetitions 3 \
  --trials 8 --backend-order balanced \
  --output /tmp/pyohttp-benchmark.json
```

By default, every backend/concurrency/batch-size matrix cell runs in a fresh
child process. `--trials` repeats the same cell in fresh children and
`--backend-order balanced` rotates every backend through each execution
position; reports retain raw trial records and median aggregates. This isolates
client state and makes per-trial process resource measurements attributable to
that backend run. `--legacy-in-process` is an explicit isolation opt-out. All
clients receive the same loopback workload.
For HTTPS, the generated or supplied fixture certificate is trusted explicitly
by each backend, including pyohttp `AsyncHTTPPool` and `AsyncHTTPClient`; verification
is not disabled. Reports keep HTTP and HTTPS as distinct cells and include
validation errors instead of relabelling failed work.

An opt-in diagnostics build can attribute `AsyncHTTPClient.get` time across the
Python/Tokio boundary:

```console
maturin develop --release --features diagnostics
python benchmarks/benchmark.py --client asynchttpclient --schemes http \
  --requests 100 --concurrency 1 --batch-size 1 --trials 1 --diagnostics
```

Diagnostics add clock calls, GIL attachment, and record bookkeeping; they are
compiled out of default builds and do not measure default-build overhead.

The harness measures this controlled local workload only. Its latency,
throughput, cancellation, resource, and server-counter results must not be
generalized to external networks, other servers, or unrelated workloads.

## Support and community

pyohttp 0.1 is alpha software. Use
[GitHub Issues](https://github.com/ckirua/pyohttp/issues) for reproducible bugs
and focused feature proposals. Do not report suspected vulnerabilities in a
public issue; follow the private process in the [security policy](docs/SECURITY.md).

- [Contributing guide](docs/CONTRIBUTING.md)
- [Code of Conduct](docs/CODE_OF_CONDUCT.md)
- [Security policy](docs/SECURITY.md)
- [Changelog](docs/CHANGELOG.md)
- [Benchmark results](docs/BENCHMARKS.md)
- [Release process](docs/RELEASING.md)
- [MIT license](LICENSE)
