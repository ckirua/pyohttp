"""Type declarations for the native :mod:`pyohttp` extension."""

from collections.abc import AsyncIterator, Mapping, Sequence
from typing import Any, Awaitable, Coroutine, TypeAlias


HeaderInput: TypeAlias = Mapping[str, str] | Sequence[tuple[str, str]]
RawHeaders: TypeAlias = tuple[tuple[bytes, bytes], ...]


class TLSConfig:
    """Verified TLS configuration for native HTTPS connections."""

    def __init__(
        self,
        *,
        ca_pem: bytes | None = ...,
        client_cert_pem: bytes | None = ...,
        client_key_pem: bytes | None = ...,
        use_native_roots: bool = ...,
    ) -> None: ...


class MultipartPart:
    """Immutable content and metadata for one multipart field."""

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
    """Immutable, buffered multipart/form-data value."""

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
    """Validated complete-body HTTP request."""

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
    """Complete response returned by :func:`request`."""

    status: int
    headers: dict[str, str]
    content: bytes
    url: str
    raw_headers: RawHeaders
    http_version: str
    @property
    def body(self) -> bytes: ...


class StreamResponse(AsyncIterator[bytes]):
    """Response whose body is consumed incrementally as byte chunks."""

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
    """Opt-in cookie storage shared by operations that receive this instance."""

    def __init__(self) -> None: ...
    def set_cookie(self, header: str, url: str) -> None: ...
    def cookie_header(self, url: str) -> str | None: ...
    def cookies(self, url: str) -> tuple[tuple[str, str], ...]: ...
    def clear(self) -> None: ...
    def len(self) -> int: ...


class WebSocket(AsyncIterator[str | bytes]):
    """Connected WebSocket with asynchronous send, receive, and close operations."""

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
) -> Coroutine[Any, Any, tuple[int, bytes]]:
    """Fetch a complete response using the legacy tuple API."""
    ...


def request(
    req: Request,
    *,
    tls: TLSConfig | None = ...,
    http2: bool = ...,
    cookie_jar: CookieJar | None = ...,
) -> Coroutine[Any, Any, Response]:
    """Fetch a validated request and return a complete response."""
    ...


def stream(
    url: str,
    *,
    tls: TLSConfig | None = ...,
    http2: bool = ...,
) -> Coroutine[Any, Any, StreamResponse]:
    """Open an HTTP/HTTPS GET response for incremental asynchronous iteration."""
    ...


def stream_request(
    req: Request,
    *,
    tls: TLSConfig | None = ...,
    http2: bool = ...,
    cookie_jar: CookieJar | None = ...,
) -> Coroutine[Any, Any, StreamResponse]:
    """Open a validated request and stream its final response body."""
    ...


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
    """Persistent HTTP/HTTPS client with retained connection settings."""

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
    """Persistent client pool retaining up to ``size`` idle connections per host."""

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
