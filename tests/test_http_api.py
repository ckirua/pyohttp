from __future__ import annotations

import asyncio
import gc
import json
import unittest
from dataclasses import dataclass
from urllib.parse import parse_qsl, urlencode, urlsplit

import pyohttp


@dataclass(frozen=True)
class RecordedRequest:
    method: str
    target: str
    headers: tuple[tuple[str, str], ...]
    body: bytes

    def header_values(self, name: str) -> list[str]:
        lowered = name.lower()
        return [value for key, value in self.headers if key.lower() == lowered]


class LocalHTTPServer:
    """Small HTTP/1.1 origin that preserves the wire details under test."""

    def __init__(self) -> None:
        self.requests: list[RecordedRequest] = []
        self.request_started = asyncio.Event()
        self.request_finished = asyncio.Event()
        self.active_requests = 0
        self.max_active_requests = 0
        self._server: asyncio.Server | None = None
        self._writers: set[asyncio.StreamWriter] = set()
        self._tasks: set[asyncio.Task[None]] = set()

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle_connection, "127.0.0.1", 0)

    @property
    def base_url(self) -> str:
        assert self._server is not None
        socket = self._server.sockets[0]
        return f"http://127.0.0.1:{socket.getsockname()[1]}"

    def url(self, target: str) -> str:
        return self.base_url + target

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
        assert task is not None
        self._tasks.add(task)
        self._writers.add(writer)
        try:
            while True:
                try:
                    head = await reader.readuntil(b"\r\n\r\n")
                except (asyncio.IncompleteReadError, ConnectionError):
                    break

                lines = head[:-4].split(b"\r\n")
                method, target, _version = lines[0].decode("ascii").split(" ", 2)
                headers = tuple(
                    (name.decode("ascii"), value.lstrip().decode("latin-1"))
                    for name, value in (line.split(b":", 1) for line in lines[1:])
                )
                content_lengths = [
                    int(value) for name, value in headers if name.lower() == "content-length"
                ]
                body = await reader.readexactly(content_lengths[-1]) if content_lengths else b""
                request = RecordedRequest(method, target, headers, body)
                self.requests.append(request)
                self.request_started.set()
                self.active_requests += 1
                self.max_active_requests = max(
                    self.max_active_requests, self.active_requests
                )
                try:
                    should_close = await self._route(reader, writer, request)
                finally:
                    self.active_requests -= 1
                    self.request_finished.set()
                requested_close = any(
                    name.lower() == "connection" and value.lower() == "close"
                    for name, value in headers
                )
                if should_close or requested_close:
                    break
        except (BrokenPipeError, ConnectionResetError):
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
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        request: RecordedRequest,
    ) -> bool:
        parsed = urlsplit(request.target)
        path = parsed.path

        if path == "/legacy":
            await self._send(writer, body=b"legacy-ok")
        elif path.startswith("/record/"):
            body = b"" if request.method == "HEAD" else path.removeprefix("/record/").encode()
            await self._send(writer, body=body)
        elif path == "/response-headers":
            await self._send(
                writer,
                headers=(
                    ("X-Repeated", "first"),
                    ("X-Repeated", "second"),
                    ("X-Binary", "\xff\x80"),
                ),
                body=b"header-body",
            )
        elif path == "/timeout":
            await asyncio.sleep(0.25)
            await self._send(writer, body=b"too late")
        elif path == "/redirect/status":
            parameters = dict(parse_qsl(parsed.query))
            await self._send(
                writer,
                status=int(parameters["status"]),
                headers=(("Location", parameters["location"]),),
            )
        elif path == "/redirect/start":
            await self._send(
                writer,
                status=302,
                headers=(
                    ("Location", "../final?via=relative"),
                    ("Set-Cookie", "sid=from-redirect; Path=/; HttpOnly"),
                    ("Set-Cookie", "hop=second; Path=/"),
                ),
            )
        elif path == "/final":
            cookie = request.header_values("cookie")
            await self._send(
                writer,
                headers=(
                    ("Set-Cookie", "terminal=stored; Path=/"),
                    ("Set-Cookie", "final=second; Path=/"),
                ),
                body=(cookie[-1] if cookie else "no-cookie").encode(),
            )
        elif path.startswith("/many/"):
            parameters = dict(parse_qsl(parsed.query))
            if delay := parameters.get("delay"):
                await asyncio.sleep(float(delay))
            await self._send(writer, body=path.removeprefix("/many/").encode())
        elif path == "/batch-fail":
            parameters = dict(parse_qsl(parsed.query))
            if delay := parameters.get("delay"):
                await asyncio.sleep(float(delay))
            writer.write(
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Length: 32\r\n"
                b"Connection: close\r\n\r\n"
                b"truncated"
            )
            await writer.drain()
            return True
        elif path == "/stream":
            await self._send_stream(writer)
            return True
        elif path == "/stream-delayed":
            await self._send_delayed_stream(writer)
            return True
        elif path == "/stream-hold":
            await self._hold_stream_open(reader, writer)
            return True
        else:
            await self._send(writer, status=404, body=b"not found")
        return False

    async def _send(
        self,
        writer: asyncio.StreamWriter,
        *,
        status: int = 200,
        headers: tuple[tuple[str, str], ...] = (),
        body: bytes = b"",
    ) -> None:
        reasons = {
            200: "OK",
            301: "Moved Permanently",
            302: "Found",
            303: "See Other",
            307: "Temporary Redirect",
            308: "Permanent Redirect",
            404: "Not Found",
        }
        response = bytearray(f"HTTP/1.1 {status} {reasons[status]}\r\n".encode())
        for name, value in headers:
            response.extend(f"{name}: {value}\r\n".encode("latin-1"))
        response.extend(f"Content-Length: {len(body)}\r\n\r\n".encode())
        response.extend(body)
        writer.write(response)
        await writer.drain()

    async def _send_stream(self, writer: asyncio.StreamWriter) -> None:
        writer.write(
            b"HTTP/1.1 200 OK\r\n"
            b"Transfer-Encoding: chunked\r\n"
            b"X-Stream: first\r\n"
            b"X-Stream: second\r\n"
            b"X-Stream-Binary: \xff\x80\r\n"
            b"Connection: close\r\n\r\n"
        )
        await writer.drain()
        for chunk in (b"alpha", b"-beta", b"-gamma"):
            writer.write(f"{len(chunk):X}\r\n".encode() + chunk + b"\r\n")
            await writer.drain()
            await asyncio.sleep(0.04)
        writer.write(b"0\r\n\r\n")
        await writer.drain()

    async def _send_delayed_stream(self, writer: asyncio.StreamWriter) -> None:
        writer.write(
            b"HTTP/1.1 200 OK\r\n"
            b"Transfer-Encoding: chunked\r\n"
            b"Connection: close\r\n\r\n"
        )
        await writer.drain()
        await asyncio.sleep(0.2)
        writer.write(b"7\r\ndelayed\r\n0\r\n\r\n")
        await writer.drain()

    async def _hold_stream_open(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        writer.write(
            b"HTTP/1.1 200 OK\r\n"
            b"Transfer-Encoding: chunked\r\n"
            b"Connection: close\r\n\r\n"
        )
        await writer.drain()
        await reader.read(1)


class HTTPAPIIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.origin = LocalHTTPServer()
        self.destination = LocalHTTPServer()
        await asyncio.gather(self.origin.start(), self.destination.start())

    async def asyncTearDown(self) -> None:
        await asyncio.gather(self.origin.close(), self.destination.close())

    def records_for(
        self, path: str, *, server: LocalHTTPServer | None = None
    ) -> list[RecordedRequest]:
        selected = self.origin if server is None else server
        return [
            request
            for request in selected.requests
            if urlsplit(request.target).path == path
        ]

    async def test_legacy_calls_remain_unchanged(self) -> None:
        self.assertTrue(hasattr(pyohttp, "AsyncHTTPClient"))
        self.assertTrue(hasattr(pyohttp, "AsyncHTTPPool"))
        self.assertFalse(hasattr(pyohttp, "Native" + "Client"))
        self.assertFalse(hasattr(pyohttp, "Native" + "Pool"))

        status, body = await pyohttp.get(self.origin.url("/legacy"))
        self.assertEqual((status, body), (200, b"legacy-ok"))

        legacy_request = pyohttp.Request(
            "post", self.origin.url("/record/positional"), (("X-Legacy", "yes"),), None, "old body"
        )
        response = await pyohttp.request(legacy_request)
        self.assertEqual((response.status, response.body), (200, b"positional"))
        recorded = self.records_for("/record/positional")[-1]
        self.assertEqual(recorded.method, "POST")
        self.assertEqual(recorded.body, b"old body")
        self.assertEqual(recorded.header_values("x-legacy"), ["yes"])

        stream = await pyohttp.stream(self.origin.url("/legacy"))
        self.assertEqual(b"".join([chunk async for chunk in stream]), b"legacy-ok")

        client = pyohttp.AsyncHTTPClient()
        pool = pyohttp.AsyncHTTPPool(2)
        try:
            self.assertEqual(await client.get(self.origin.url("/legacy")), (200, b"legacy-ok"))
            self.assertEqual(
                await pool.get_many([self.origin.url("/legacy"), self.origin.url("/legacy")]),
                [(200, b"legacy-ok"), (200, b"legacy-ok")],
            )
        finally:
            client.close()
            pool.close()

    async def test_client_get_returns_status_and_body_tuple(self) -> None:
        client = pyohttp.AsyncHTTPClient()
        try:
            result = await client.get(self.origin.url("/legacy"))
        finally:
            client.close()
        self.assertEqual(result, (200, b"legacy-ok"))

    async def test_get_preserves_legacy_no_redirect_behavior(self) -> None:
        result = await pyohttp.get(self.origin.url("/redirect/start"))

        self.assertEqual(result, (302, b""))
        self.assertEqual(
            [urlsplit(request.target).path for request in self.origin.requests],
            ["/redirect/start"],
        )

    async def test_client_request_keeps_rich_redirect_behavior(self) -> None:
        client = pyohttp.AsyncHTTPClient()
        try:
            response = await client.request(
                pyohttp.Request("GET", self.origin.url("/redirect/start"))
            )
        finally:
            client.close()

        self.assertEqual(response.status, 200)
        self.assertEqual(response.url, self.origin.url("/final?via=relative"))
        self.assertEqual(response.body, b"no-cookie")
        self.assertEqual(
            [urlsplit(request.target).path for request in self.origin.requests],
            ["/redirect/start", "/final"],
        )

    async def test_closed_client_and_pool_reject_get(self) -> None:
        client = pyohttp.AsyncHTTPClient()
        client.close()
        self.assertTrue(client.closed)
        with self.assertRaisesRegex(RuntimeError, "client is closed"):
            await client.get(self.origin.url("/legacy"))

        pool = pyohttp.AsyncHTTPPool(2)
        pool.close()
        self.assertTrue(pool.closed)
        with self.assertRaisesRegex(RuntimeError, "client is closed"):
            await pool.get(self.origin.url("/legacy"))

    async def test_cancelled_client_get_allows_following_request(self) -> None:
        client = pyohttp.AsyncHTTPClient()
        pending = asyncio.ensure_future(client.get(self.origin.url("/stream-hold")))
        try:
            await asyncio.wait_for(self.origin.request_started.wait(), timeout=1.0)
            pending.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await pending
            await asyncio.wait_for(self.origin.request_finished.wait(), timeout=1.0)
            self.assertEqual(
                await client.get(self.origin.url("/legacy")),
                (200, b"legacy-ok"),
            )
        finally:
            client.close()

    async def test_pool_get_many_returns_results_in_input_order(self) -> None:
        pool = pyohttp.AsyncHTTPPool(2)
        urls = [
            self.origin.url("/many/first?delay=0.08"),
            self.origin.url("/many/second?delay=0.01"),
            self.origin.url("/many/third?delay=0.03"),
        ]
        try:
            results = await pool.get_many(urls)
        finally:
            pool.close()

        self.assertEqual(
            results,
            [(200, b"first"), (200, b"second"), (200, b"third")],
        )

    async def test_request_duplicate_headers_params_and_content_reach_wire(self) -> None:
        request = pyohttp.Request(
            "post",
            self.origin.url("/record/content?existing=one"),
            headers=(("X-Order", "first"), ("x-order", "second"), ("X-Order", "third")),
            params={"sp ace": "a/b", "unicode": "\N{CHECK MARK}"},
            content="snowman: \N{SNOWMAN}",
        )
        self.assertEqual(
            request.header_items,
            (("X-Order", "first"), ("x-order", "second"), ("X-Order", "third")),
        )
        self.assertEqual(request.headers, {"x-order": "first, second, third"})

        response = await pyohttp.request(request)
        self.assertEqual(response.content, b"content")
        recorded = self.records_for("/record/content")[-1]
        self.assertEqual(recorded.method, "POST")
        self.assertEqual(recorded.header_values("x-order"), ["first", "second", "third"])
        self.assertEqual(
            dict(parse_qsl(urlsplit(recorded.target).query)),
            {"existing": "one", "sp ace": "a/b", "unicode": "\N{CHECK MARK}"},
        )
        self.assertEqual(recorded.body, "snowman: \N{SNOWMAN}".encode())

    async def test_one_request_reuses_prepared_metadata_and_reserializes_json(
        self,
    ) -> None:
        payload = {"generation": 1, "values": ["initial"]}
        proxy = self.origin.base_url
        request = pyohttp.Request(
            "post",
            self.destination.url("/record/reused?existing=one"),
            headers=(
                ("X-Reused", "first"),
                ("x-reused", "second"),
                ("X-Reused", "third"),
            ),
            params={"sp ace": "a/b", "unicode": "\N{CHECK MARK}"},
            json=payload,
            proxy=proxy,
        )
        self.assertEqual(request.proxy, proxy)
        self.assertEqual(
            request.header_items,
            (
                ("X-Reused", "first"),
                ("x-reused", "second"),
                ("X-Reused", "third"),
            ),
        )
        self.assertEqual(
            request.params,
            {"sp ace": "a/b", "unicode": "\N{CHECK MARK}"},
        )

        client = pyohttp.AsyncHTTPClient()
        try:
            first = await client.request(request)
            payload["generation"] = 2
            payload["values"].append("sequential")
            second = await client.request(request)
            payload["generation"] = 3
            payload["values"].append("concurrent")
            concurrent = await asyncio.gather(
                client.request(request),
                client.request(request),
            )
        finally:
            client.close()

        self.assertEqual(
            [first.body, second.body, *(response.body for response in concurrent)],
            [b"reused"] * 4,
        )
        recorded = self.records_for("/record/reused")
        self.assertEqual(len(recorded), 4)
        self.assertEqual(
            [json.loads(item.body)["generation"] for item in recorded],
            [1, 2, 3, 3],
        )
        self.assertEqual(json.loads(recorded[0].body)["values"], ["initial"])
        self.assertEqual(
            json.loads(recorded[1].body)["values"],
            ["initial", "sequential"],
        )
        self.assertEqual(
            [item.header_values("x-reused") for item in recorded],
            [["first", "second", "third"]] * 4,
        )
        self.assertEqual(
            [dict(parse_qsl(urlsplit(item.target).query)) for item in recorded],
            [
                {
                    "existing": "one",
                    "sp ace": "a/b",
                    "unicode": "\N{CHECK MARK}",
                }
            ]
            * 4,
        )

    def test_request_constructor_validation_order_and_messages(self) -> None:
        valid_url = self.origin.url("/record/never-sent")
        cases = (
            (
                ("GET", "relative/path"),
                {"content": b"body", "json": {}},
                'invalid URL "relative/path": invalid format',
            ),
            (
                ("GET", valid_url),
                {"content": b"body", "json": {}, "timeout": 0},
                "content and json are mutually exclusive",
            ),
            (
                ("GET", valid_url),
                {
                    "timeout": 0,
                    "proxy": "ftp://proxy.invalid",
                    "headers": (("bad header", "value"),),
                },
                "timeout must be a finite positive number",
            ),
            (
                ("GET", valid_url),
                {
                    "proxy": "ftp://proxy.invalid",
                    "headers": (("bad header", "value"),),
                },
                "invalid proxy URL: expected an explicit http:// or https:// URL",
            ),
        )
        for args, kwargs, expected in cases:
            with self.subTest(expected=expected):
                with self.assertRaises(ValueError) as caught:
                    pyohttp.Request(*args, **kwargs)
                self.assertEqual(str(caught.exception), expected)

        with self.assertRaises(ValueError) as method_error:
            pyohttp.Request("bad method", valid_url)
        self.assertTrue(str(method_error.exception).startswith("invalid HTTP method:"))

        with self.assertRaises(ValueError) as header_error:
            pyohttp.Request("GET", valid_url, headers=(("bad header", "value"),))
        self.assertTrue(str(header_error.exception).startswith("invalid header name "))

    async def test_json_and_multipart_have_exact_wire_representation(self) -> None:
        payload = {"kind": "json", "values": [1, 2], "enabled": True}
        json_response = await pyohttp.request(
            pyohttp.Request("POST", self.origin.url("/record/json"), json=payload)
        )
        self.assertEqual(json_response.body, b"json")
        json_wire = self.records_for("/record/json")[-1]
        self.assertEqual(json_wire.header_values("content-type"), ["application/json"])
        self.assertEqual(json.loads(json_wire.body), payload)

        multipart = pyohttp.Multipart(
            (
                ("field", "text"),
                (
                    "upload",
                    pyohttp.MultipartPart(
                        b"\x00payload",
                        filename="data.bin",
                        content_type="application/octet-stream",
                        headers=(("X-Part", "one"), ("X-Part", "two")),
                    ),
                ),
            ),
            boundary="WireBoundary",
        )
        multipart_response = await pyohttp.request(
            pyohttp.Request("POST", self.origin.url("/record/multipart"), multipart=multipart)
        )
        self.assertEqual(multipart_response.body, b"multipart")
        multipart_wire = self.records_for("/record/multipart")[-1]
        self.assertEqual(
            multipart_wire.header_values("content-type"),
            ["multipart/form-data; boundary=WireBoundary"],
        )
        self.assertEqual(
            multipart_wire.body,
            b"--WireBoundary\r\n"
            b'Content-Disposition: form-data; name="field"\r\n'
            b"\r\n"
            b"text\r\n"
            b"--WireBoundary\r\n"
            b'Content-Disposition: form-data; name="upload"; filename="data.bin"\r\n'
            b"Content-Type: application/octet-stream\r\n"
            b"X-Part: one\r\n"
            b"X-Part: two\r\n"
            b"\r\n"
            b"\x00payload\r\n"
            b"--WireBoundary--\r\n",
        )

    async def test_response_materializes_headers_lazily_and_repeatedly(self) -> None:
        unused = await pyohttp.request(
            pyohttp.Request("GET", self.origin.url("/response-headers"))
        )
        self.assertEqual(unused.body, b"header-body")

        response = await pyohttp.request(
            pyohttp.Request("GET", self.origin.url("/response-headers"))
        )
        self.assertEqual(response.body, b"header-body")
        first_headers = response.headers
        second_headers = response.headers
        self.assertIsNot(first_headers, second_headers)
        self.assertEqual(first_headers, second_headers)
        self.assertEqual(first_headers["x-repeated"], "first, second")
        self.assertEqual(first_headers["x-binary"], "")

        first_raw_headers = response.raw_headers
        second_raw_headers = response.raw_headers
        self.assertIsNot(first_raw_headers, second_raw_headers)
        self.assertEqual(first_raw_headers, second_raw_headers)
        self.assertEqual(
            [item for item in first_raw_headers if item[0] == b"x-repeated"],
            [(b"x-repeated", b"first"), (b"x-repeated", b"second")],
        )
        self.assertIn((b"x-binary", b"\xff\x80"), first_raw_headers)
        self.assertEqual(response.http_version, "HTTP/1.1")
        self.assertEqual(response.url, self.origin.url("/response-headers"))

        redirected = await pyohttp.request(
            pyohttp.Request("GET", self.origin.url("/redirect/start"))
        )
        self.assertEqual(redirected.status, 200)
        self.assertEqual(redirected.url, self.origin.url("/final?via=relative"))
        self.assertEqual(redirected.body, b"no-cookie")

    async def test_cookie_jar_ingests_each_redirect_hop_and_injects_cookie(self) -> None:
        jar = pyohttp.CookieJar()
        response = await pyohttp.request(
            pyohttp.Request("GET", self.origin.url("/redirect/start")), cookie_jar=jar
        )
        self.assertEqual(
            set(response.body.decode().split("; ")),
            {"sid=from-redirect", "hop=second"},
        )
        final_request = self.records_for("/final")[-1]
        self.assertEqual(
            set(final_request.header_values("cookie")[-1].split("; ")),
            {"sid=from-redirect", "hop=second"},
        )
        self.assertEqual(
            dict(jar.cookies(self.origin.url("/final"))),
            {"sid": "from-redirect", "hop": "second", "terminal": "stored", "final": "second"},
        )
        header = jar.cookie_header(self.origin.url("/record/cookie-check"))
        self.assertIsNotNone(header)
        self.assertEqual(
            set(header.split("; ")),
            {"sid=from-redirect", "hop=second", "terminal=stored", "final=second"},
        )

    async def test_cross_authority_redirect_strips_sensitive_headers_and_recomputes_cookie(
        self,
    ) -> None:
        destination_url = self.destination.url("/record/cross-authority")
        redirect_url = self.origin.url(
            "/redirect/status?"
            + urlencode({"status": 302, "location": destination_url})
        )
        source_authority = urlsplit(self.origin.base_url).netloc
        destination_authority = urlsplit(destination_url).netloc
        jar = pyohttp.CookieJar()
        jar.set_cookie("destination=jar; Path=/", destination_url)

        response = await pyohttp.request(
            pyohttp.Request(
                "GET",
                redirect_url,
                headers=(
                    ("Authorization", "Bearer source-secret"),
                    ("Cookie", "source=explicit"),
                    ("Host", source_authority),
                ),
            ),
            cookie_jar=jar,
        )
        self.assertEqual(response.body, b"cross-authority")

        source_request = self.records_for("/redirect/status")[-1]
        self.assertEqual(source_request.header_values("authorization"), ["Bearer source-secret"])
        self.assertEqual(source_request.header_values("cookie"), ["source=explicit"])
        self.assertEqual(source_request.header_values("host"), [source_authority])

        destination_request = self.records_for(
            "/record/cross-authority", server=self.destination
        )[-1]
        self.assertEqual(destination_request.header_values("authorization"), [])
        self.assertEqual(destination_request.header_values("cookie"), ["destination=jar"])
        self.assertEqual(destination_request.header_values("host"), [destination_authority])

    async def test_redirect_status_method_and_body_semantics(self) -> None:
        cases = (
            (301, "GET", "GET", True),
            (301, "POST", "GET", False),
            (301, "PUT", "PUT", True),
            (301, "DELETE", "DELETE", True),
            (302, "GET", "GET", True),
            (302, "POST", "GET", False),
            (302, "PUT", "PUT", True),
            (302, "DELETE", "DELETE", True),
            (303, "GET", "GET", False),
            (303, "POST", "GET", False),
            (303, "PUT", "GET", False),
            (303, "DELETE", "GET", False),
            (303, "HEAD", "HEAD", True),
            (307, "GET", "GET", True),
            (307, "POST", "POST", True),
            (307, "PUT", "PUT", True),
            (307, "DELETE", "DELETE", True),
            (307, "HEAD", "HEAD", True),
            (308, "GET", "GET", True),
            (308, "POST", "POST", True),
            (308, "PUT", "PUT", True),
            (308, "DELETE", "DELETE", True),
            (308, "HEAD", "HEAD", True),
        )
        for status, method, expected_method, preserves_body in cases:
            with self.subTest(status=status, method=method):
                target = f"/record/redirect-{status}-{method.lower()}"
                redirect_url = self.origin.url(
                    "/redirect/status?"
                    + urlencode({"status": status, "location": target})
                )
                body = f"{status}:{method}".encode()
                response = await pyohttp.request(
                    pyohttp.Request(method, redirect_url, content=body)
                )
                self.assertEqual(response.status, 200)

                redirected = self.records_for(target)[-1]
                self.assertEqual(redirected.method, expected_method)
                self.assertEqual(redirected.body, body if preserves_body else b"")

    async def test_complete_and_streaming_timeouts_raise_builtin_timeout_error(self) -> None:
        operations = (pyohttp.request, pyohttp.stream_request)
        for operation in operations:
            with self.subTest(operation=operation.__name__):
                request = pyohttp.Request(
                    "GET", self.origin.url("/timeout"), timeout=0.02
                )
                with self.assertRaises(TimeoutError):
                    await operation(request)

    async def test_stream_request_exposes_chunks_and_lazy_metadata(self) -> None:
        request = pyohttp.Request("GET", self.origin.url("/stream"))
        stream = await pyohttp.stream_request(request)
        self.assertEqual(stream.status, 200)
        self.assertEqual(stream.url, self.origin.url("/stream"))
        self.assertEqual(stream.http_version, "HTTP/1.1")

        first_chunk = await anext(stream)
        first_headers = stream.headers
        second_headers = stream.headers
        self.assertIsNot(first_headers, second_headers)
        self.assertEqual(first_headers, second_headers)
        self.assertEqual(first_headers["x-stream"], "first, second")
        self.assertEqual(first_headers["x-stream-binary"], "")

        first_raw_headers = stream.raw_headers
        second_raw_headers = stream.raw_headers
        self.assertIsNot(first_raw_headers, second_raw_headers)
        self.assertEqual(first_raw_headers, second_raw_headers)
        self.assertEqual(
            [item for item in first_raw_headers if item[0] == b"x-stream"],
            [(b"x-stream", b"first"), (b"x-stream", b"second")],
        )
        self.assertIn((b"x-stream-binary", b"\xff\x80"), first_raw_headers)

        chunks = [first_chunk, *[chunk async for chunk in stream]]
        self.assertEqual(chunks, [b"alpha", b"-beta", b"-gamma"])
        self.assertTrue(all(isinstance(chunk, bytes) and chunk for chunk in chunks))
        with self.assertRaises(StopAsyncIteration):
            await anext(stream)

        closable = await pyohttp.stream_request(request)
        self.assertEqual(await anext(closable), b"alpha")
        await closable.aclose()
        with self.assertRaises(StopAsyncIteration):
            await anext(closable)
        await closable.aclose()

    async def test_stream_aclose_wakes_active_delayed_read(self) -> None:
        stream = await pyohttp.stream(self.origin.url("/stream-hold"))
        pending_read = asyncio.ensure_future(anext(stream))
        await asyncio.sleep(0)

        await asyncio.wait_for(stream.aclose(), timeout=0.1)
        with self.assertRaises(StopAsyncIteration):
            await asyncio.wait_for(pending_read, timeout=0.1)
        await asyncio.wait_for(stream.aclose(), timeout=0.1)

    async def test_cancelled_aclose_releases_body_while_stream_remains_alive(self) -> None:
        stream = await pyohttp.stream(self.origin.url("/stream-hold"))
        pending_reads = [asyncio.ensure_future(anext(stream)) for _ in range(32)]
        await asyncio.sleep(0)

        pending_close = asyncio.ensure_future(stream.aclose())
        await asyncio.sleep(0)
        self.assertTrue(pending_close.cancel())
        with self.assertRaises(asyncio.CancelledError):
            await pending_close

        results = await asyncio.wait_for(
            asyncio.gather(*pending_reads, return_exceptions=True),
            timeout=0.5,
        )
        self.assertTrue(all(isinstance(result, StopAsyncIteration) for result in results))
        async with asyncio.timeout(0.5):
            while self.origin.active_requests:
                await asyncio.sleep(0.01)
        with self.assertRaises(StopAsyncIteration):
            await anext(stream)

    async def test_cancelled_stream_read_releases_state_for_next_read(self) -> None:
        stream = await pyohttp.stream(self.origin.url("/stream-delayed"))
        pending_read = asyncio.ensure_future(anext(stream))
        await asyncio.sleep(0.02)
        pending_read.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await pending_read

        self.assertEqual(
            await asyncio.wait_for(anext(stream), timeout=0.4),
            b"delayed",
        )
        with self.assertRaises(StopAsyncIteration):
            await anext(stream)

    async def test_concurrent_stream_reads_are_serialized_and_closed(self) -> None:
        stream = await pyohttp.stream(self.origin.url("/stream-hold"))
        first_read = asyncio.ensure_future(anext(stream))
        second_read = asyncio.ensure_future(anext(stream))
        await asyncio.sleep(0)

        await asyncio.wait_for(stream.aclose(), timeout=0.1)
        for pending_read in (first_read, second_read):
            with self.assertRaises(StopAsyncIteration):
                await asyncio.wait_for(pending_read, timeout=0.1)

    async def test_dropped_stream_releases_incoming_body(self) -> None:
        stream = await pyohttp.stream(self.origin.url("/stream-hold"))
        self.assertEqual(self.origin.active_requests, 1)

        del stream
        gc.collect()
        async with asyncio.timeout(0.5):
            while self.origin.active_requests:
                await asyncio.sleep(0.01)

    async def test_client_and_pool_close_with_open_streams_is_prompt(self) -> None:
        for owner in (pyohttp.AsyncHTTPClient(), pyohttp.AsyncHTTPPool(1)):
            with self.subTest(owner=type(owner).__name__):
                stream = await owner.stream(self.origin.url("/stream-hold"))
                pending_read = asyncio.ensure_future(anext(stream))
                await asyncio.sleep(0)

                owner.close()
                self.assertTrue(owner.closed)
                await asyncio.wait_for(stream.aclose(), timeout=0.1)
                with self.assertRaises(StopAsyncIteration):
                    await asyncio.wait_for(pending_read, timeout=0.1)

    async def test_pool_get_many_overlaps_with_size_bound_and_preserves_order(
        self,
    ) -> None:
        pool = pyohttp.AsyncHTTPPool(2)
        try:
            urls = [
                self.origin.url("/many/first?delay=0.12"),
                self.origin.url("/many/second?delay=0.03"),
                self.origin.url("/many/third?delay=0.06"),
                self.origin.url("/many/fourth?delay=0.01"),
            ]
            results = await pool.get_many(urls)
        finally:
            pool.close()

        self.assertEqual(
            results,
            [(200, b"first"), (200, b"second"), (200, b"third"), (200, b"fourth")],
        )
        self.assertEqual(self.origin.max_active_requests, 2)
        self.assertEqual(self.origin.active_requests, 0)

    async def test_pool_get_many_validates_every_url_before_any_io(self) -> None:
        pool = pyohttp.AsyncHTTPPool(2)
        try:
            with self.assertRaisesRegex(ValueError, "invalid URL"):
                pool.get_many(
                    [
                        self.origin.url("/many/would-have-run"),
                        "relative/path",
                        self.origin.url("/many/also-would-have-run"),
                    ]
                )
            await asyncio.sleep(0)
            self.assertEqual(self.origin.requests, [])
        finally:
            pool.close()

    async def test_pool_get_many_reports_body_failure_index_and_cancels_queue(
        self,
    ) -> None:
        pool = pyohttp.AsyncHTTPPool(2)
        try:
            with self.assertRaisesRegex(
                RuntimeError,
                r"get_many input index 1: failed to read complete HTTP body",
            ):
                await pool.get_many(
                    [
                        self.origin.url("/many/in-flight?delay=0.15"),
                        self.origin.url("/batch-fail"),
                        self.origin.url("/many/must-not-start"),
                    ]
                )
        finally:
            pool.close()

        paths = [urlsplit(request.target).path for request in self.origin.requests]
        self.assertIn("/many/in-flight", paths)
        self.assertIn("/batch-fail", paths)
        self.assertNotIn("/many/must-not-start", paths)

    async def test_client_pool_close_rejection_and_ordered_request_many(self) -> None:
        client = pyohttp.AsyncHTTPClient()
        self.assertFalse(client.closed)
        self.assertEqual(await client.get(self.origin.url("/legacy")), (200, b"legacy-ok"))
        client.close()
        self.assertTrue(client.closed)
        with self.assertRaisesRegex(RuntimeError, "client is closed"):
            await client.get(self.origin.url("/legacy"))

        pool = pyohttp.AsyncHTTPPool(3)
        requests = [
            pyohttp.Request("GET", self.origin.url(f"/many/{name}"))
            for name in ("first", "second", "third")
        ]
        responses = await pool.request_many(requests)
        self.assertEqual([response.body for response in responses], [b"first", b"second", b"third"])
        self.assertEqual([response.url for response in responses], [request.url for request in requests])
        pool.close()
        self.assertTrue(pool.closed)
        with self.assertRaisesRegex(RuntimeError, "client is closed"):
            await pool.request_many(requests)
        with self.assertRaisesRegex(RuntimeError, "client is closed"):
            pool.get_many([self.origin.url("/many/closed")])


if __name__ == "__main__":
    unittest.main()
