from __future__ import annotations

import asyncio
import shutil
import ssl
import subprocess
import tempfile
import unittest
from pathlib import Path
from typing import Any

import pyohttp

try:
    from websockets.asyncio.server import ServerConnection, serve
except ImportError:  # pragma: no cover - exercised only in environments without the optional fixture
    ServerConnection = Any  # type: ignore[assignment,misc]
    serve = None


class ConnectProxy:
    """Small explicit CONNECT proxy used only as a loopback test fixture."""

    def __init__(self, *, reject: bool = False) -> None:
        self.reject = reject
        self.requests: list[str] = []
        self._server: asyncio.Server | None = None
        self._tasks: set[asyncio.Task[None]] = set()

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._accept, "127.0.0.1", 0)

    @property
    def url(self) -> str:
        assert self._server is not None
        port = self._server.sockets[0].getsockname()[1]
        return f"http://127.0.0.1:{port}"

    def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.create_task(self._handle(reader, writer))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _handle(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        upstream_writer: asyncio.StreamWriter | None = None
        try:
            request = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 2)
            first_line = request.split(b"\r\n", 1)[0].decode("ascii")
            self.requests.append(first_line)
            method, authority, version = first_line.split(" ")
            if method != "CONNECT" or version != "HTTP/1.1":
                writer.write(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
                await writer.drain()
                return
            if self.reject:
                writer.write(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
                await writer.drain()
                return

            host, port_text = authority.rsplit(":", 1)
            upstream_reader, upstream_writer = await asyncio.open_connection(
                host, int(port_text)
            )
            writer.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            await writer.drain()

            async def relay(
                source: asyncio.StreamReader, destination: asyncio.StreamWriter
            ) -> None:
                while data := await source.read(65536):
                    destination.write(data)
                    await destination.drain()
                if destination.can_write_eof():
                    destination.write_eof()

            await asyncio.gather(
                relay(reader, upstream_writer), relay(upstream_reader, writer)
            )
        finally:
            if upstream_writer is not None:
                upstream_writer.close()
                await upstream_writer.wait_closed()
            writer.close()
            await writer.wait_closed()

    async def close(self) -> None:
        if self._server is not None:
            self._server.close()
        tasks = tuple(self._tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        if self._server is not None:
            await self._server.wait_closed()


@unittest.skipIf(serve is None, "websockets 16 asyncio fixtures are not installed")
class WebSocketIntegrationTests(unittest.IsolatedAsyncioTestCase):
    _tempdir: tempfile.TemporaryDirectory[str] | None = None
    _ca_pem: bytes | None = None
    _server_ssl: ssl.SSLContext | None = None
    _openssl_missing = False

    @classmethod
    def setUpClass(cls) -> None:
        super().setUpClass()
        openssl = shutil.which("openssl")
        if openssl is None:
            cls._openssl_missing = True
            return

        cls._tempdir = tempfile.TemporaryDirectory(prefix="pyohttp-websocket-")
        root = Path(cls._tempdir.name)
        ca_key = root / "ca.key"
        ca_pem = root / "ca.pem"
        server_key = root / "server.key"
        server_csr = root / "server.csr"
        server_pem = root / "server.pem"
        extensions = root / "server.ext"
        extensions.write_text(
            "subjectAltName=DNS:localhost,IP:127.0.0.1\n"
            "extendedKeyUsage=serverAuth\n",
            encoding="ascii",
        )

        commands = (
            (
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-days",
                "1",
                "-keyout",
                str(ca_key),
                "-out",
                str(ca_pem),
                "-subj",
                "/CN=pyohttp websocket test CA",
            ),
            (
                "req",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-keyout",
                str(server_key),
                "-out",
                str(server_csr),
                "-subj",
                "/CN=localhost",
            ),
            (
                "x509",
                "-req",
                "-in",
                str(server_csr),
                "-CA",
                str(ca_pem),
                "-CAkey",
                str(ca_key),
                "-CAcreateserial",
                "-days",
                "1",
                "-out",
                str(server_pem),
                "-extfile",
                str(extensions),
            ),
        )
        for arguments in commands:
            subprocess.run(
                (openssl, *arguments),
                check=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )

        cls._ca_pem = ca_pem.read_bytes()
        cls._server_ssl = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        cls._server_ssl.load_cert_chain(server_pem, server_key)

    @classmethod
    def tearDownClass(cls) -> None:
        if cls._tempdir is not None:
            cls._tempdir.cleanup()
        super().tearDownClass()

    @staticmethod
    def _select_subprotocol(
        connection: ServerConnection, offered: list[str]
    ) -> str | None:
        del connection
        return "chat" if "chat" in offered else None

    async def asyncSetUp(self) -> None:
        self.handshakes: list[dict[str, str | None]] = []
        self._servers: list[Any] = []
        self._sockets: list[Any] = []
        self.ws_server = await serve(
            self._echo,
            "127.0.0.1",
            0,
            subprotocols=("chat",),
            select_subprotocol=self._select_subprotocol,
            process_response=self._process_response,
        )
        self._servers.append(self.ws_server)
        ws_port = self.ws_server.sockets[0].getsockname()[1]
        self.ws_url = f"ws://127.0.0.1:{ws_port}/echo"

        self.wss_server = None
        self.wss_url = None
        if self._server_ssl is not None:
            self.wss_server = await serve(
                self._echo,
                "127.0.0.1",
                0,
                ssl=self._server_ssl,
                subprotocols=("chat",),
                select_subprotocol=self._select_subprotocol,
                process_response=self._process_response,
            )
            self._servers.append(self.wss_server)
            wss_port = self.wss_server.sockets[0].getsockname()[1]
            self.wss_url = f"wss://localhost:{wss_port}/echo"

    async def asyncTearDown(self) -> None:
        await asyncio.gather(
            *(socket.aclose() for socket in self._sockets if not socket.closed)
        )
        self._sockets.clear()
        for server in self._servers:
            server.close()
        await asyncio.gather(*(server.wait_closed() for server in self._servers))

    def _track(self, socket: Any) -> Any:
        self._sockets.append(socket)
        return socket

    async def _echo(self, connection: ServerConnection) -> None:
        request_headers = connection.request.headers
        self.handshakes.append(
            {
                "cookie": request_headers.get("Cookie"),
                "x-client": request_headers.get("X-Client"),
            }
        )
        async for message in connection:
            await connection.send(message)

    @staticmethod
    def _process_response(
        connection: ServerConnection, request: Any, response: Any
    ) -> Any:
        del connection, request
        response.headers["X-Pyohttp-Raw"] = "one"
        response.headers["X-Pyohttp-Raw"] = "two"
        response.headers["Set-Cookie"] = "handshake=stored; Path=/; SameSite=Lax"
        return response

    async def test_module_echo_metadata_iteration_ping_and_close(self) -> None:
        socket = self._track(
            await pyohttp.websocket(
                self.ws_url,
                headers=[("X-Client", "module")],
                subprotocols=("chat", "unused"),
                timeout=2,
            )
        )
        self.assertEqual(socket.url, self.ws_url)
        self.assertEqual(socket.subprotocol, "chat")
        self.assertFalse(socket.closed)
        self.assertEqual(socket.response_headers["x-pyohttp-raw"], "one, two")
        self.assertEqual(
            [value for name, value in socket.raw_response_headers if name == b"x-pyohttp-raw"],
            [b"one", b"two"],
        )
        self.assertEqual(self.handshakes[-1]["x-client"], "module")

        await socket.send_text("text payload")
        self.assertEqual(await socket.recv(), "text payload")
        await socket.send_bytes(b"\x00binary payload")
        self.assertEqual(await socket.recv(), b"\x00binary payload")

        iterator = socket.__aiter__()
        self.assertIs(iterator, socket)
        await socket.send_text("iter text")
        await socket.send_bytes(b"iter bytes")
        self.assertEqual(await anext(iterator), "iter text")
        self.assertEqual(await anext(iterator), b"iter bytes")

        await socket.ping(b"health")
        await socket.send_text("after ping")
        self.assertEqual(await socket.recv(), "after ping")
        await socket.close(code=1000, reason="done")
        self.assertTrue(socket.closed)
        self.assertIsNone(await socket.recv())
        await socket.aclose()
        await socket.aclose()
        await socket.close()

        context_socket = self._track(await pyohttp.websocket(self.ws_url))
        async with context_socket as entered:
            self.assertIs(entered, context_socket)
            await entered.send_text("context")
            self.assertEqual(await entered.recv(), "context")
        self.assertTrue(context_socket.closed)
        await context_socket.aclose()

    async def test_async_http_client_and_pool_websocket_factories(self) -> None:
        client = pyohttp.AsyncHTTPClient()
        pool = pyohttp.AsyncHTTPPool(2)
        sockets = []
        try:
            client_socket = self._track(
                await client.websocket(self.ws_url, timeout=2)
            )
            sockets.append(client_socket)
            await client_socket.send_text("client")
            self.assertEqual(await client_socket.recv(), "client")

            pool_socket = self._track(await pool.websocket(self.ws_url, timeout=2))
            sockets.append(pool_socket)
            await pool_socket.send_bytes(b"pool")
            self.assertEqual(await pool_socket.recv(), b"pool")
        finally:
            await asyncio.gather(*(socket.aclose() for socket in sockets))
            client.close()
            pool.close()
        self.assertTrue(client.closed)
        self.assertTrue(pool.closed)

    async def test_wss_requires_trust_and_accepts_custom_ca(self) -> None:
        if self._openssl_missing:
            self.skipTest("openssl executable is not installed; cannot create a trusted local CA")
        assert self.wss_url is not None
        assert self._ca_pem is not None

        loop = asyncio.get_running_loop()
        previous_handler = loop.get_exception_handler()

        def ignore_expected_untrusted_client(
            active_loop: asyncio.AbstractEventLoop, context: dict[str, Any]
        ) -> None:
            error = context.get("exception")
            if isinstance(error, ssl.SSLError) and "UNKNOWN_CA" in str(error).upper():
                return
            if previous_handler is None:
                active_loop.default_exception_handler(context)
            else:
                previous_handler(active_loop, context)

        loop.set_exception_handler(ignore_expected_untrusted_client)
        try:
            with self.assertRaises(OSError):
                await pyohttp.websocket(self.wss_url, timeout=2)
            await asyncio.sleep(0)
        finally:
            loop.set_exception_handler(previous_handler)

        tls = pyohttp.TLSConfig(ca_pem=self._ca_pem, use_native_roots=False)
        socket = self._track(
            await pyohttp.websocket(self.wss_url, tls=tls, timeout=2)
        )
        try:
            await socket.send_text("verified")
            self.assertEqual(await socket.recv(), "verified")
        finally:
            await socket.aclose()

    async def test_cookie_jar_sends_cookie_and_ingests_handshake_cookie(self) -> None:
        jar = pyohttp.CookieJar()
        cookie_url = self.ws_url.replace("ws://", "http://", 1)
        jar.set_cookie("outbound=ready; Path=/", cookie_url)

        socket = self._track(
            await pyohttp.websocket(self.ws_url, cookie_jar=jar, timeout=2)
        )
        await socket.aclose()

        outbound = self.handshakes[-1]["cookie"]
        self.assertIsNotNone(outbound)
        self.assertIn("outbound=ready", outbound)
        stored = jar.cookie_header(cookie_url)
        self.assertIsNotNone(stored)
        self.assertIn("outbound=ready", stored)
        self.assertIn("handshake=stored", stored)

    async def test_explicit_connect_proxy_and_no_direct_fallback(self) -> None:
        proxy = ConnectProxy()
        await proxy.start()
        try:
            socket = self._track(
                await pyohttp.websocket(self.ws_url, proxy=proxy.url, timeout=2)
            )
            try:
                await socket.send_text("proxied")
                self.assertEqual(await socket.recv(), "proxied")
            finally:
                await asyncio.wait_for(socket.aclose(), 5)
            authority = self.ws_url.removeprefix("ws://").split("/", 1)[0]
            self.assertEqual(proxy.requests, [f"CONNECT {authority} HTTP/1.1"])
        finally:
            await asyncio.wait_for(proxy.close(), 5)

        before = len(self.handshakes)
        rejecting_proxy = ConnectProxy(reject=True)
        await rejecting_proxy.start()
        try:
            with self.assertRaisesRegex(OSError, "proxy connection failed"):
                await pyohttp.websocket(
                    self.ws_url, proxy=rejecting_proxy.url, timeout=2
                )
            self.assertEqual(len(rejecting_proxy.requests), 1)
            await asyncio.sleep(0)
            self.assertEqual(len(self.handshakes), before)
        finally:
            await asyncio.wait_for(rejecting_proxy.close(), 5)


if __name__ == "__main__":
    unittest.main()
