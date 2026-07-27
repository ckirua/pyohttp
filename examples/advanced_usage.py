"""Exercise pyohttp's rich APIs against a deterministic loopback fixture.

The example uses only the Python standard library besides the installed
``pyohttp`` extension. It binds to 127.0.0.1, owns the fixture lifetime, and
never contacts an external service.
"""

from __future__ import annotations

import argparse
import asyncio
import json
from dataclasses import dataclass
from urllib.parse import urlsplit


@dataclass(frozen=True)
class _RecordedRequest:
    method: str
    target: str
    headers: tuple[tuple[str, str], ...]
    body: bytes

    def header_values(self, name: str) -> list[str]:
        lowered = name.lower()
        return [value for key, value in self.headers if key.lower() == lowered]


class _LoopbackFixture:
    """Minimal HTTP/1.1 fixture that preserves duplicate wire headers."""

    def __init__(self, port: int) -> None:
        self._port = port
        self._server: asyncio.Server | None = None
        self._writers: set[asyncio.StreamWriter] = set()
        self._tasks: set[asyncio.Task[None]] = set()
        self.requests: list[_RecordedRequest] = []

    async def __aenter__(self) -> _LoopbackFixture:
        self._server = await asyncio.start_server(
            self._handle_connection, "127.0.0.1", self._port
        )
        return self

    async def __aexit__(
        self, exc_type: object, exc_value: object, traceback: object
    ) -> None:
        await self.close()

    @property
    def base_url(self) -> str:
        if self._server is None or not self._server.sockets:
            raise RuntimeError("loopback fixture is not running")
        port = self._server.sockets[0].getsockname()[1]
        return f"http://127.0.0.1:{port}"

    def url(self, target: str) -> str:
        return f"{self.base_url}{target}"

    def last_request(self, path: str) -> _RecordedRequest:
        for request in reversed(self.requests):
            if urlsplit(request.target).path == path:
                return request
        raise RuntimeError(f"fixture did not receive a request for {path!r}")

    async def close(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

        writers = tuple(self._writers)
        for writer in writers:
            writer.close()
        if writers:
            await asyncio.gather(
                *(writer.wait_closed() for writer in writers), return_exceptions=True
            )

        tasks = tuple(self._tasks)
        if tasks:
            _, pending = await asyncio.wait(tasks, timeout=1.0)
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
        self._tasks.clear()
        self._writers.clear()

    async def _handle_connection(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        task = asyncio.current_task()
        if task is None:
            writer.close()
            return
        self._tasks.add(task)
        self._writers.add(writer)
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            lines = head[:-4].split(b"\r\n")
            method, target, _version = lines[0].decode("ascii").split(" ", 2)
            headers = tuple(
                (name.decode("ascii"), value.lstrip().decode("latin-1"))
                for name, value in (line.split(b":", 1) for line in lines[1:])
            )
            lengths = [
                int(value)
                for name, value in headers
                if name.lower() == "content-length"
            ]
            body = await reader.readexactly(lengths[-1]) if lengths else b""
            request = _RecordedRequest(method, target, headers, body)
            self.requests.append(request)
            await self._route(writer, request)
        except (asyncio.IncompleteReadError, BrokenPipeError, ConnectionError):
            pass
        finally:
            self._writers.discard(writer)
            writer.close()
            try:
                await writer.wait_closed()
            except ConnectionError:
                pass
            self._tasks.discard(task)

    async def _route(
        self, writer: asyncio.StreamWriter, request: _RecordedRequest
    ) -> None:
        path = urlsplit(request.target).path
        if path == "/headers":
            await self._send(
                writer,
                headers=(("X-Repeated", "first"), ("X-Repeated", "second")),
                body=b"headers-ok",
            )
        elif path == "/redirect/start":
            await self._send(
                writer,
                status=302,
                headers=(
                    ("Location", "../final?via=relative"),
                    ("Set-Cookie", "sid=from-redirect; Path=/; HttpOnly"),
                ),
            )
        elif path == "/final":
            cookies = request.header_values("cookie")
            await self._send(
                writer,
                headers=(("Set-Cookie", "terminal=stored; Path=/"),),
                body=(cookies[-1] if cookies else "no-cookie").encode(),
            )
        elif path == "/multipart":
            await self._send(writer, body=b"multipart-ok")
        elif path == "/stream":
            await self._send_stream(writer)
        else:
            await self._send(writer, status=404, body=b"not-found")

    async def _send(
        self,
        writer: asyncio.StreamWriter,
        *,
        status: int = 200,
        headers: tuple[tuple[str, str], ...] = (),
        body: bytes = b"",
    ) -> None:
        reasons = {200: "OK", 302: "Found", 404: "Not Found"}
        response = bytearray(f"HTTP/1.1 {status} {reasons[status]}\r\n".encode())
        for name, value in headers:
            response.extend(f"{name}: {value}\r\n".encode("latin-1"))
        response.extend(
            f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode()
        )
        response.extend(body)
        writer.write(response)
        await writer.drain()

    async def _send_stream(self, writer: asyncio.StreamWriter) -> None:
        writer.write(
            b"HTTP/1.1 200 OK\r\n"
            b"Transfer-Encoding: chunked\r\n"
            b"X-Stream: first\r\n"
            b"X-Stream: second\r\n"
            b"Connection: close\r\n\r\n"
        )
        await writer.drain()
        for chunk in (b"alpha", b"-beta", b"-gamma"):
            writer.write(f"{len(chunk):X}\r\n".encode() + chunk + b"\r\n")
            await writer.drain()
            await asyncio.sleep(0.01)
        writer.write(b"0\r\n\r\n")
        await writer.drain()


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Validate pyohttp rich APIs against a local-only HTTP fixture.",
        epilog=(
            "Install pyohttp first: python -m pip install maturin && "
            "maturin develop --release"
        ),
    )
    parser.add_argument(
        "--port",
        type=int,
        default=0,
        help="loopback fixture port (0 chooses a free port; default: 0)",
    )
    return parser.parse_args()


def _decoded_headers(
    headers: tuple[tuple[bytes, bytes], ...],
) -> list[tuple[str, str]]:
    return [
        (name.decode("ascii"), value.decode("latin-1")) for name, value in headers
    ]


async def _run(port: int) -> None:
    # Import after argument parsing so --help works before maturin installation.
    from pyohttp import AsyncHTTPClient, CookieJar, Multipart, MultipartPart, Request

    async with _LoopbackFixture(port) as fixture:
        jar = CookieJar()
        client = AsyncHTTPClient(cookie_jar=jar)
        try:
            request_headers = (
                ("X-Order", "first"),
                ("x-order", "second"),
                ("X-Order", "third"),
            )
            header_request = Request(
                "GET", fixture.url("/headers"), headers=request_headers
            )
            if header_request.header_items != request_headers:
                raise RuntimeError(
                    f"request header order changed: {header_request.header_items!r}"
                )
            header_response = await client.request(header_request)
            repeated_response_headers = tuple(
                item
                for item in header_response.raw_headers
                if item[0] == b"x-repeated"
            )
            recorded_headers = fixture.last_request("/headers").header_values(
                "x-order"
            )
            if recorded_headers != ["first", "second", "third"]:
                raise RuntimeError(
                    f"duplicate request headers changed on the wire: {recorded_headers!r}"
                )
            if repeated_response_headers != (
                (b"x-repeated", b"first"),
                (b"x-repeated", b"second"),
            ):
                raise RuntimeError(
                    "duplicate response headers changed: "
                    f"{repeated_response_headers!r}"
                )
            if (
                header_response.status != 200
                or header_response.body != b"headers-ok"
                or header_response.headers["x-repeated"] != "first, second"
                or header_response.http_version != "HTTP/1.1"
            ):
                raise RuntimeError("unexpected rich header response metadata")
            print(
                json.dumps(
                    {
                        "operation": "duplicate_headers",
                        "request": request_headers,
                        "response": _decoded_headers(repeated_response_headers),
                    }
                )
            )

            redirect_response = await client.request(
                Request("GET", fixture.url("/redirect/start"))
            )
            expected_final_url = fixture.url("/final?via=relative")
            if (
                redirect_response.status != 200
                or redirect_response.url != expected_final_url
                or redirect_response.body != b"sid=from-redirect"
            ):
                raise RuntimeError(
                    "unexpected redirect result: "
                    f"status={redirect_response.status}, "
                    f"url={redirect_response.url!r}, "
                    f"body={redirect_response.body!r}"
                )
            stored_cookies = dict(jar.cookies(fixture.url("/final")))
            if stored_cookies != {
                "sid": "from-redirect",
                "terminal": "stored",
            }:
                raise RuntimeError(f"unexpected cookies: {stored_cookies!r}")
            print(
                json.dumps(
                    {
                        "operation": "relative_redirect_and_cookies",
                        "final_url": redirect_response.url,
                        "cookies": stored_cookies,
                    }
                )
            )

            multipart = Multipart(
                (
                    ("field", "text"),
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
            multipart_response = await client.request(
                Request("POST", fixture.url("/multipart"), multipart=multipart)
            )
            multipart_wire = fixture.last_request("/multipart")
            expected_multipart = (
                b"--ExampleBoundary\r\n"
                b'Content-Disposition: form-data; name="field"\r\n'
                b"\r\n"
                b"text\r\n"
                b"--ExampleBoundary\r\n"
                b'Content-Disposition: form-data; name="upload"; filename="data.bin"\r\n'
                b"Content-Type: application/octet-stream\r\n"
                b"X-Part: one\r\n"
                b"X-Part: two\r\n"
                b"\r\n"
                b"\x00payload\r\n"
                b"--ExampleBoundary--\r\n"
            )
            if (
                multipart_response.status != 200
                or multipart_response.body != b"multipart-ok"
                or multipart_wire.header_values("content-type")
                != [multipart.content_type]
                or multipart_wire.body != expected_multipart
            ):
                raise RuntimeError("multipart request did not match its wire contract")
            print(
                json.dumps(
                    {
                        "operation": "multipart",
                        "content_type": multipart.content_type,
                        "parts": [name for name, _part in multipart.parts],
                        "wire_bytes": len(multipart_wire.body),
                    }
                )
            )

            stream = await client.stream_request(
                Request(
                    "GET",
                    fixture.url("/stream"),
                    headers=(("X-Stream-Request", "rich"),),
                    timeout=5.0,
                )
            )
            chunks: list[bytes] = []
            try:
                async for chunk in stream:
                    chunks.append(chunk)
                stream_body = b"".join(chunks)
                stream_headers = tuple(
                    item for item in stream.raw_headers if item[0] == b"x-stream"
                )
                if (
                    stream.status != 200
                    or stream.url != fixture.url("/stream")
                    or stream.http_version != "HTTP/1.1"
                    or stream.headers["x-stream"] != "first, second"
                    or stream_headers
                    != ((b"x-stream", b"first"), (b"x-stream", b"second"))
                    or stream_body != b"alpha-beta-gamma"
                ):
                    raise RuntimeError("unexpected rich stream response")
                print(
                    json.dumps(
                        {
                            "operation": "async_http_client_stream_request",
                            "status": stream.status,
                            "url": stream.url,
                            "http_version": stream.http_version,
                            "raw_headers": _decoded_headers(stream_headers),
                            "chunks": len(chunks),
                            "body": stream_body.decode(),
                        }
                    )
                )
            finally:
                await stream.aclose()
        finally:
            client.close()
        if not client.closed:
            raise RuntimeError("AsyncHTTPClient did not close")


def main() -> int:
    args = _arguments()
    if args.port < 0 or args.port > 65535:
        raise SystemExit("--port must be between 0 and 65535")
    try:
        asyncio.run(_run(args.port))
    except Exception as error:
        print(json.dumps({"error": str(error)}))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
