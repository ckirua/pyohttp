from __future__ import annotations

import asyncio
import base64
import contextlib
import http.server
import select
import shutil
import socket
import socketserver
import ssl
import subprocess
import tempfile
import threading
import time
import unittest
from pathlib import Path
from urllib.parse import urlsplit

import pyohttp


_MAX_HEADER_BYTES = 64 * 1024
_IO_TIMEOUT = 3.0
_RELAY_TIMEOUT = 5.0


class _QuietThreadingHTTPServer(http.server.ThreadingHTTPServer):
    daemon_threads = True
    block_on_close = True

    def handle_error(self, request: object, client_address: object) -> None:
        # Expected TLS verification failures close during the handshake.
        pass


class _OriginHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"

    def do_GET(self) -> None:
        headers = {name.lower(): value for name, value in self.headers.items()}
        with self.server.records_lock:
            self.server.records.append((self.path, headers))
        if self.path == self.server.blocked_path:
            self.server.blocked_started.set()
            self.server.blocked_release.wait(_IO_TIMEOUT)
        body = f"origin:{self.path}".encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:
        pass


class _Origin:
    def __init__(
        self,
        *,
        tls_context: ssl.SSLContext | None = None,
        blocked_path: str | None = None,
    ) -> None:
        self._server = _QuietThreadingHTTPServer(("127.0.0.1", 0), _OriginHandler)
        self._server.records = []
        self._server.records_lock = threading.Lock()
        self._server.blocked_path = blocked_path
        self._server.blocked_started = threading.Event()
        self._server.blocked_release = threading.Event()
        if tls_context is not None:
            self._server.socket = tls_context.wrap_socket(
                self._server.socket, server_side=True
            )
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self.scheme = "https" if tls_context is not None else "http"

    def __enter__(self) -> "_Origin":
        self._thread.start()
        return self

    def __exit__(self, *exc_info: object) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2)
        if self._thread.is_alive():
            raise RuntimeError("origin server thread did not stop")

    @property
    def port(self) -> int:
        return self._server.server_address[1]

    def url(self, path: str = "/") -> str:
        return f"{self.scheme}://127.0.0.1:{self.port}{path}"

    @property
    def records(self) -> list[tuple[str, dict[str, str]]]:
        with self._server.records_lock:
            return list(self._server.records)

    @property
    def blocked_started(self) -> threading.Event:
        return self._server.blocked_started

    def release_blocked_request(self) -> None:
        self._server.blocked_release.set()


class _BoundedProxyServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True
    block_on_close = True

    def handle_error(self, request: object, client_address: object) -> None:
        # Client-side verification failures abort an HTTPS handshake by design.
        pass


class _ProxyHandler(socketserver.BaseRequestHandler):
    def handle(self) -> None:
        self.request.settimeout(_IO_TIMEOUT)
        try:
            header_block, remainder = self._read_headers()
            request_line, headers = self._parse_headers(header_block)
            method, target, version = request_line.split(" ", 2)
            if version not in ("HTTP/1.0", "HTTP/1.1"):
                return
            authorization = headers.get("proxy-authorization")
            self.server.record(method, target, authorization)
            if self.server.reject_407 or (
                self.server.expected_authorization is not None
                and authorization != self.server.expected_authorization
            ):
                self.request.sendall(
                    b"HTTP/1.1 407 Proxy Authentication Required\r\n"
                    b"Proxy-Authenticate: Basic realm=\"local-test\"\r\n"
                    b"Content-Length: 0\r\nConnection: close\r\n\r\n"
                )
                return
            if method == "CONNECT":
                self._connect(target)
            else:
                self._forward(method, target, version, headers, remainder)
        except (ConnectionError, OSError, ValueError):
            return

    def _read_headers(self) -> tuple[bytes, bytes]:
        data = bytearray()
        while b"\r\n\r\n" not in data:
            if len(data) >= _MAX_HEADER_BYTES:
                raise ValueError("proxy request headers exceed bound")
            chunk = self.request.recv(min(4096, _MAX_HEADER_BYTES - len(data)))
            if not chunk:
                raise ConnectionError("client closed before headers")
            data.extend(chunk)
        end = data.index(b"\r\n\r\n") + 4
        return bytes(data[:end]), bytes(data[end:])

    @staticmethod
    def _parse_headers(block: bytes) -> tuple[str, dict[str, str]]:
        lines = block[:-4].decode("iso-8859-1").split("\r\n")
        headers: dict[str, str] = {}
        for line in lines[1:]:
            name, value = line.split(":", 1)
            headers[name.strip().lower()] = value.strip()
        return lines[0], headers

    def _connect(self, authority: str) -> None:
        host, port_text = authority.rsplit(":", 1)
        host = host.strip("[]")
        with socket.create_connection((host, int(port_text)), timeout=_IO_TIMEOUT) as upstream:
            upstream.settimeout(_IO_TIMEOUT)
            self.request.sendall(
                b"HTTP/1.1 200 Connection Established\r\n"
                b"Proxy-Agent: local-test\r\n\r\n"
            )
            self._relay(self.request, upstream)

    def _forward(
        self,
        method: str,
        target: str,
        version: str,
        headers: dict[str, str],
        remainder: bytes,
    ) -> None:
        parsed = urlsplit(target)
        if parsed.scheme != "http" or parsed.hostname is None:
            raise ValueError("forward requests must use absolute-form HTTP URLs")
        port = parsed.port or 80
        path = parsed.path or "/"
        if parsed.query:
            path += "?" + parsed.query
        outgoing = [f"{method} {path} {version}\r\n".encode("ascii")]
        for name, value in headers.items():
            if name not in ("proxy-authorization", "proxy-connection", "connection"):
                outgoing.append(f"{name}: {value}\r\n".encode("iso-8859-1"))
        outgoing.append(b"Connection: close\r\n\r\n")
        with socket.create_connection(
            (parsed.hostname, port), timeout=_IO_TIMEOUT
        ) as upstream:
            upstream.settimeout(_IO_TIMEOUT)
            upstream.sendall(b"".join(outgoing) + remainder)
            while True:
                chunk = upstream.recv(16 * 1024)
                if not chunk:
                    return
                self.request.sendall(chunk)

    @staticmethod
    def _relay(client: socket.socket, upstream: socket.socket) -> None:
        deadline = time.monotonic() + _RELAY_TIMEOUT
        sockets = (client, upstream)
        while time.monotonic() < deadline:
            readable, _, _ = select.select(sockets, (), (), 0.2)
            if not readable:
                continue
            for source in readable:
                data = source.recv(16 * 1024)
                if not data:
                    return
                destination = upstream if source is client else client
                destination.sendall(data)
        raise TimeoutError("bounded proxy tunnel exceeded relay deadline")


class _Proxy:
    def __init__(
        self,
        *,
        tls_context: ssl.SSLContext | None = None,
        expected_authorization: str | None = None,
        reject_407: bool = False,
    ) -> None:
        self._server = _BoundedProxyServer(("127.0.0.1", 0), _ProxyHandler)
        self._server.events = []
        self._server.events_lock = threading.Lock()
        self._server.expected_authorization = expected_authorization
        self._server.reject_407 = reject_407

        def record(method: str, target: str, authorization: str | None) -> None:
            with self._server.events_lock:
                self._server.events.append((method, target, authorization))

        self._server.record = record
        if tls_context is not None:
            self._server.socket = tls_context.wrap_socket(
                self._server.socket, server_side=True
            )
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self.scheme = "https" if tls_context is not None else "http"

    def __enter__(self) -> "_Proxy":
        self._thread.start()
        return self

    def __exit__(self, *exc_info: object) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2)
        if self._thread.is_alive():
            raise RuntimeError("proxy server thread did not stop")

    @property
    def port(self) -> int:
        return self._server.server_address[1]

    def url(self, userinfo: str | None = None) -> str:
        credentials = f"{userinfo}@" if userinfo is not None else ""
        return f"{self.scheme}://{credentials}127.0.0.1:{self.port}"

    @property
    def events(self) -> list[tuple[str, str, str | None]]:
        with self._server.events_lock:
            return list(self._server.events)


@contextlib.contextmanager
def _reserved_then_closed_port():
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    yield port


@unittest.skipUnless(shutil.which("openssl"), "openssl executable is required")
class ProxyIntegrationTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls._tempdir = tempfile.TemporaryDirectory(prefix="pyohttp-proxy-test-")
        directory = Path(cls._tempdir.name)
        cls.ca_pem = directory / "ca.pem"
        ca_key = directory / "ca.key"
        cert_pem = directory / "server.pem"
        cert_key = directory / "server.key"
        csr = directory / "server.csr"
        extensions = directory / "server.ext"
        extensions.write_text(
            "subjectAltName=DNS:localhost,IP:127.0.0.1\n"
            "extendedKeyUsage=serverAuth\n"
            "keyUsage=digitalSignature,keyEncipherment\n",
            encoding="ascii",
        )
        commands = (
            (
                "openssl",
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-sha256",
                "-days",
                "1",
                "-subj",
                "/CN=pyohttp-local-test-ca",
                "-keyout",
                str(ca_key),
                "-out",
                str(cls.ca_pem),
            ),
            (
                "openssl",
                "req",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-sha256",
                "-subj",
                "/CN=localhost",
                "-keyout",
                str(cert_key),
                "-out",
                str(csr),
            ),
            (
                "openssl",
                "x509",
                "-req",
                "-sha256",
                "-days",
                "1",
                "-in",
                str(csr),
                "-CA",
                str(cls.ca_pem),
                "-CAkey",
                str(ca_key),
                "-CAcreateserial",
                "-extfile",
                str(extensions),
                "-out",
                str(cert_pem),
            ),
        )
        try:
            for command in commands:
                subprocess.run(
                    command,
                    check=True,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE,
                    timeout=15,
                )
            cls.server_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            cls.server_tls.load_cert_chain(cert_pem, cert_key)
            cls.client_tls = pyohttp.TLSConfig(
                ca_pem=cls.ca_pem.read_bytes(), use_native_roots=False
            )
        except BaseException:
            cls._tempdir.cleanup()
            raise

    @classmethod
    def tearDownClass(cls) -> None:
        cls._tempdir.cleanup()

    async def test_anonymous_http_proxy_uses_absolute_form(self) -> None:
        with _Origin() as origin, _Proxy() as proxy:
            url = origin.url("/forwarded?item=one")
            response = await pyohttp.request(
                pyohttp.Request("GET", url, timeout=2, proxy=proxy.url())
            )

            self.assertEqual(response.status, 200)
            self.assertEqual(response.content, b"origin:/forwarded?item=one")
            self.assertEqual(proxy.events, [("GET", url, None)])
            self.assertEqual(origin.records[0][0], "/forwarded?item=one")
            self.assertNotIn("proxy-authorization", origin.records[0][1])

    async def test_https_origin_tunnels_through_http_proxy_with_custom_ca(self) -> None:
        with _Origin(tls_context=self.server_tls) as origin, _Proxy() as proxy:
            url = origin.url("/through-connect")
            response = await pyohttp.request(
                pyohttp.Request("GET", url, timeout=2, proxy=proxy.url()),
                tls=self.client_tls,
            )

            self.assertEqual(response.status, 200)
            self.assertEqual(response.content, b"origin:/through-connect")
            self.assertEqual(
                proxy.events, [("CONNECT", f"127.0.0.1:{origin.port}", None)]
            )
            self.assertNotIn("proxy-authorization", origin.records[0][1])

    async def test_https_proxy_is_verified_for_http_and_https_origins(self) -> None:
        with (
            _Origin() as http_origin,
            _Origin(tls_context=self.server_tls) as https_origin,
            _Proxy(tls_context=self.server_tls) as proxy,
        ):
            with self.assertRaises(OSError):
                await pyohttp.request(
                    pyohttp.Request(
                        "GET", http_origin.url("/untrusted"), timeout=2, proxy=proxy.url()
                    )
                )
            self.assertEqual(http_origin.records, [])

            http_response = await pyohttp.request(
                pyohttp.Request(
                    "GET", http_origin.url("/verified-proxy"), timeout=2, proxy=proxy.url()
                ),
                tls=self.client_tls,
            )
            https_response = await pyohttp.request(
                pyohttp.Request(
                    "GET",
                    https_origin.url("/verified-double-tls"),
                    timeout=2,
                    proxy=proxy.url(),
                ),
                tls=self.client_tls,
            )

            self.assertEqual(http_response.content, b"origin:/verified-proxy")
            self.assertEqual(https_response.content, b"origin:/verified-double-tls")
            self.assertIn(
                ("GET", http_origin.url("/verified-proxy"), None), proxy.events
            )
            self.assertIn(
                ("CONNECT", f"127.0.0.1:{https_origin.port}", None), proxy.events
            )

    async def test_https_proxy_basic_userinfo_does_not_leak_to_origin(self) -> None:
        expected = "Basic " + base64.b64encode(b"user name:p@ss").decode("ascii")
        with (
            _Origin(tls_context=self.server_tls) as origin,
            _Proxy(
                tls_context=self.server_tls, expected_authorization=expected
            ) as proxy,
        ):
            response = await pyohttp.request(
                pyohttp.Request(
                    "GET",
                    origin.url("/authenticated-tunnel"),
                    timeout=2,
                    proxy=proxy.url("user%20name:p%40ss"),
                ),
                tls=self.client_tls,
            )

            self.assertEqual(response.status, 200)
            self.assertEqual(
                proxy.events,
                [("CONNECT", f"127.0.0.1:{origin.port}", expected)],
            )
            self.assertNotIn("proxy-authorization", origin.records[0][1])

    def test_credentials_on_http_proxy_are_rejected_synchronously(self) -> None:
        with self.assertRaisesRegex(
            ValueError, "credentials are only allowed on HTTPS proxies"
        ):
            pyohttp.Request(
                "GET",
                "http://127.0.0.1/",
                proxy="http://user:password@127.0.0.1:8080",
            )

    async def test_proxy_407_never_falls_back_to_direct_origin(self) -> None:
        with (
            _Origin(tls_context=self.server_tls) as origin,
            _Proxy(reject_407=True) as proxy,
        ):
            with self.assertRaises(OSError):
                await pyohttp.request(
                    pyohttp.Request(
                        "GET", origin.url("/must-not-arrive"), timeout=2, proxy=proxy.url()
                    ),
                    tls=self.client_tls,
                )

            self.assertEqual(origin.records, [])
            self.assertEqual(
                proxy.events, [("CONNECT", f"127.0.0.1:{origin.port}", None)]
            )

    async def test_unreachable_proxy_never_falls_back_to_direct_origin(self) -> None:
        with _Origin() as origin, _reserved_then_closed_port() as proxy_port:
            with self.assertRaises(OSError):
                await pyohttp.request(
                    pyohttp.Request(
                        "GET",
                        origin.url("/must-not-arrive"),
                        timeout=1,
                        proxy=f"http://127.0.0.1:{proxy_port}",
                    )
                )
            self.assertEqual(origin.records, [])

    async def test_proxy_cache_lock_is_not_held_across_network_await(self) -> None:
        with (
            _Origin(blocked_path="/blocked") as origin,
            _Proxy() as first_proxy,
            _Proxy() as second_proxy,
        ):
            client = pyohttp.AsyncHTTPClient()
            blocked = asyncio.ensure_future(
                client.request(
                    pyohttp.Request(
                        "GET",
                        origin.url("/blocked"),
                        timeout=2,
                        proxy=first_proxy.url(),
                    )
                )
            )
            try:
                started = await asyncio.to_thread(origin.blocked_started.wait, 1)
                self.assertTrue(started, "blocked request did not reach the origin")
                response = await asyncio.wait_for(
                    client.request(
                        pyohttp.Request(
                            "GET",
                            origin.url("/independent"),
                            timeout=2,
                            proxy=second_proxy.url(),
                        )
                    ),
                    1,
                )
                self.assertEqual(response.content, b"origin:/independent")
            finally:
                origin.release_blocked_request()
                await asyncio.wait_for(blocked, 2)
                client.close()


if __name__ == "__main__":
    unittest.main()
