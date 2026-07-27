import asyncio
import contextlib
import shutil
import ssl
import subprocess
import tempfile
import unittest
from pathlib import Path

import pyohttp

try:
    import h2.config
    import h2.connection
    import h2.events
except ImportError:
    h2 = None


async def _serve_http1(reader, writer):
    await reader.readuntil(b"\r\n\r\n")
    body = b"h1"
    writer.write(
        b"HTTP/1.1 200 OK\r\n"
        b"Content-Type: text/plain\r\n"
        b"Content-Length: 2\r\n"
        b"Connection: close\r\n"
        b"\r\n" + body
    )
    await writer.drain()


async def _serve_http2(reader, writer):
    connection = h2.connection.H2Connection(
        config=h2.config.H2Configuration(client_side=False, header_encoding="utf-8")
    )
    connection.initiate_connection()
    writer.write(connection.data_to_send())
    await writer.drain()

    responded = set()
    while data := await reader.read(65535):
        events = connection.receive_data(data)
        for event in events:
            if isinstance(event, h2.events.DataReceived):
                connection.acknowledge_received_data(
                    event.flow_controlled_length, event.stream_id
                )
            elif isinstance(event, h2.events.StreamEnded) and event.stream_id not in responded:
                responded.add(event.stream_id)
                connection.send_headers(
                    event.stream_id,
                    [
                        (":status", "200"),
                        ("content-type", "text/plain"),
                        ("content-length", "2"),
                    ],
                )
                connection.send_data(event.stream_id, b"h2", end_stream=True)
            elif isinstance(event, h2.events.ConnectionTerminated):
                return
        pending = connection.data_to_send()
        if pending:
            writer.write(pending)
            await writer.drain()


class _TlsServer:
    def __init__(self, context, *, supports_http2=False):
        self.context = context
        self.supports_http2 = supports_http2
        self.server = None
        self.port = None
        self._tasks = set()
        self._writers = set()
        self.errors = []

    async def start(self):
        self.server = await asyncio.start_server(
            self._connected,
            "127.0.0.1",
            0,
            ssl=self.context,
        )
        self.port = self.server.sockets[0].getsockname()[1]
        return self

    def _connected(self, reader, writer):
        task = asyncio.create_task(self._run_connection(reader, writer))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _run_connection(self, reader, writer):
        self._writers.add(writer)
        try:
            protocol = writer.get_extra_info("ssl_object").selected_alpn_protocol()
            if self.supports_http2 and protocol == "h2":
                await _serve_http2(reader, writer)
            else:
                await _serve_http1(reader, writer)
        except (asyncio.IncompleteReadError, ConnectionError, ssl.SSLError):
            pass
        except asyncio.CancelledError:
            raise
        except BaseException as error:
            self.errors.append(error)
        finally:
            self._writers.discard(writer)
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()

    async def close(self):
        if self.server is not None:
            self.server.close()
            await self.server.wait_closed()
        writers = tuple(self._writers)
        for writer in writers:
            writer.close()
        for writer in writers:
            with contextlib.suppress(Exception):
                await writer.wait_closed()
        tasks = tuple(self._tasks)
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    @property
    def url(self):
        return f"https://127.0.0.1:{self.port}/"


class TLSAndHTTP2Tests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.openssl = shutil.which("openssl")
        if cls.openssl is None:
            raise unittest.SkipTest("openssl is required to generate local TLS fixtures")

        cls._temporary_directory = tempfile.TemporaryDirectory(
            prefix="pyohttp-tls-tests-"
        )
        cls.cert_dir = Path(cls._temporary_directory.name)
        cls._generate_certificates()
        cls.ca_pem = (cls.cert_dir / "ca.pem").read_bytes()
        cls.server_cert = cls.cert_dir / "server.pem"
        cls.server_key = cls.cert_dir / "server.key"
        cls.client_pem = (cls.cert_dir / "client.pem").read_bytes()
        cls.client_key_pem = (cls.cert_dir / "client.key").read_bytes()
        cls.mismatched_key_pem = cls.server_key.read_bytes()

    @classmethod
    def tearDownClass(cls):
        cls._temporary_directory.cleanup()
        super().tearDownClass()

    @classmethod
    def _openssl(cls, *arguments):
        completed = subprocess.run(
            [cls.openssl, *arguments],
            cwd=cls.cert_dir,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            check=False,
        )
        if completed.returncode:
            raise RuntimeError(
                f"openssl {' '.join(arguments)} failed: {completed.stderr.strip()}"
            )

    @classmethod
    def _generate_certificates(cls):
        cls._openssl(
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-sha256",
            "-nodes",
            "-days",
            "2",
            "-subj",
            "/CN=pyohttp local test CA",
            "-addext",
            "basicConstraints=critical,CA:TRUE",
            "-addext",
            "keyUsage=critical,keyCertSign,cRLSign",
            "-keyout",
            "ca.key",
            "-out",
            "ca.pem",
        )
        (cls.cert_dir / "server.ext").write_text(
            "basicConstraints=critical,CA:FALSE\n"
            "keyUsage=critical,digitalSignature,keyEncipherment\n"
            "extendedKeyUsage=serverAuth\n"
            "subjectAltName=DNS:localhost,IP:127.0.0.1\n",
            encoding="ascii",
        )
        cls._openssl(
            "req",
            "-newkey",
            "rsa:2048",
            "-sha256",
            "-nodes",
            "-subj",
            "/CN=localhost",
            "-keyout",
            "server.key",
            "-out",
            "server.csr",
        )
        cls._openssl(
            "x509",
            "-req",
            "-sha256",
            "-days",
            "2",
            "-in",
            "server.csr",
            "-CA",
            "ca.pem",
            "-CAkey",
            "ca.key",
            "-CAcreateserial",
            "-extfile",
            "server.ext",
            "-out",
            "server.pem",
        )
        (cls.cert_dir / "client.ext").write_text(
            "basicConstraints=critical,CA:FALSE\n"
            "keyUsage=critical,digitalSignature\n"
            "extendedKeyUsage=clientAuth\n",
            encoding="ascii",
        )
        cls._openssl(
            "req",
            "-newkey",
            "rsa:2048",
            "-sha256",
            "-nodes",
            "-subj",
            "/CN=pyohttp local test client",
            "-keyout",
            "client.key",
            "-out",
            "client.csr",
        )
        cls._openssl(
            "x509",
            "-req",
            "-sha256",
            "-days",
            "2",
            "-in",
            "client.csr",
            "-CA",
            "ca.pem",
            "-CAkey",
            "ca.key",
            "-CAserial",
            "ca.srl",
            "-extfile",
            "client.ext",
            "-out",
            "client.pem",
        )

    async def asyncSetUp(self):
        self.loop = asyncio.get_running_loop()
        self._previous_exception_handler = self.loop.get_exception_handler()
        self.loop.set_exception_handler(self._handle_loop_exception)
        server_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server_context.load_cert_chain(self.server_cert, self.server_key)
        server_context.set_alpn_protocols(["http/1.1"])
        self.http1_server = await _TlsServer(server_context).start()

        mtls_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        mtls_context.load_cert_chain(self.server_cert, self.server_key)
        mtls_context.load_verify_locations(cafile=self.cert_dir / "ca.pem")
        mtls_context.verify_mode = ssl.CERT_REQUIRED
        mtls_context.set_alpn_protocols(["http/1.1"])
        self.mtls_server = await _TlsServer(mtls_context).start()

        self.http2_server = None
        if h2 is not None:
            http2_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            http2_context.load_cert_chain(self.server_cert, self.server_key)
            http2_context.set_alpn_protocols(["h2", "http/1.1"])
            self.http2_server = await _TlsServer(
                http2_context, supports_http2=True
            ).start()

    def _handle_loop_exception(self, loop, context):
        error = context.get("exception")
        expected_tls_alerts = {
            "PEER_DID_NOT_RETURN_A_CERTIFICATE",
            "TLSV1_ALERT_UNKNOWN_CA",
        }
        if isinstance(error, ssl.SSLError) and error.reason in expected_tls_alerts:
            return
        if self._previous_exception_handler is not None:
            self._previous_exception_handler(loop, context)
        else:
            loop.default_exception_handler(context)

    async def asyncTearDown(self):
        servers = [self.http1_server, self.mtls_server]
        if self.http2_server is not None:
            servers.append(self.http2_server)
        await asyncio.gather(*(server.close() for server in servers))
        self.loop.set_exception_handler(self._previous_exception_handler)
        fixture_errors = [error for server in servers for error in server.errors]
        self.assertEqual([], fixture_errors, f"TLS fixture errors: {fixture_errors!r}")

    def _trust(self, *, native_roots=False):
        return pyohttp.TLSConfig(
            ca_pem=self.ca_pem, use_native_roots=native_roots
        )

    async def test_private_ca_trust_and_module_request_and_stream(self):
        with self.assertRaises(OSError):
            await pyohttp.get(self.http1_server.url)

        additive = self._trust(native_roots=True)
        response = await pyohttp.request(
            pyohttp.Request("GET", self.http1_server.url), tls=additive
        )
        self.assertEqual(200, response.status)
        self.assertEqual(b"h1", response.content)
        self.assertEqual("HTTP/1.1", response.http_version)

        replacement = self._trust()
        stream = await pyohttp.stream(self.http1_server.url, tls=replacement)
        async with stream:
            body = b"".join([chunk async for chunk in stream])
        self.assertEqual(200, stream.status)
        self.assertEqual(b"h1", body)
        self.assertEqual("HTTP/1.1", stream.http_version)

    async def test_invalid_tls_and_mutual_tls_configuration_is_rejected(self):
        invalid_configurations = [
            {"ca_pem": b"", "use_native_roots": False},
            {"ca_pem": b"not a certificate", "use_native_roots": False},
            {"client_cert_pem": self.client_pem},
            {"client_key_pem": self.client_key_pem},
            {
                "ca_pem": self.ca_pem,
                "client_cert_pem": b"",
                "client_key_pem": self.client_key_pem,
                "use_native_roots": False,
            },
            {
                "ca_pem": self.ca_pem,
                "client_cert_pem": b"",
                "client_key_pem": b"",
                "use_native_roots": False,
            },
            {
                "ca_pem": self.ca_pem,
                "client_cert_pem": b"not a certificate",
                "client_key_pem": self.client_key_pem,
                "use_native_roots": False,
            },
            {
                "ca_pem": self.ca_pem,
                "client_cert_pem": self.client_pem,
                "client_key_pem": b"not a private key",
                "use_native_roots": False,
            },
            {
                "ca_pem": self.ca_pem,
                "client_cert_pem": self.client_pem,
                "client_key_pem": self.mismatched_key_pem,
                "use_native_roots": False,
            },
        ]
        for configuration in invalid_configurations:
            with self.subTest(configuration=tuple(configuration)):
                with self.assertRaises(ValueError):
                    pyohttp.TLSConfig(**configuration)

    async def test_mutual_tls_rejects_absent_client_and_async_http_client_succeeds(self):
        with self.assertRaises(OSError):
            await pyohttp.request(
                pyohttp.Request("GET", self.mtls_server.url), tls=self._trust()
            )

        mutual_tls = pyohttp.TLSConfig(
            ca_pem=self.ca_pem,
            client_cert_pem=self.client_pem,
            client_key_pem=self.client_key_pem,
            use_native_roots=False,
        )
        client = pyohttp.AsyncHTTPClient(tls=mutual_tls)
        try:
            status, body = await client.get(self.mtls_server.url)
            self.assertEqual((200, b"h1"), (status, body))
        finally:
            client.close()
        self.assertTrue(client.closed)

    async def test_http2_negotiation_h1_mode_and_h1_fallback(self):
        if h2 is None:
            self.skipTest("the optional h2 module is required for the local HTTP/2 fixture")

        trust = self._trust()
        h2_response = await pyohttp.request(
            pyohttp.Request("GET", self.http2_server.url),
            tls=trust,
            http2=True,
        )
        self.assertEqual(b"h2", h2_response.content)
        self.assertEqual("HTTP/2", h2_response.http_version)

        h1_response = await pyohttp.request(
            pyohttp.Request("GET", self.http1_server.url),
            tls=trust,
            http2=False,
        )
        self.assertEqual(b"h1", h1_response.content)
        self.assertEqual("HTTP/1.1", h1_response.http_version)

        pool = pyohttp.AsyncHTTPPool(2, tls=trust, http2=True)
        try:
            fallback = await pool.request(
                pyohttp.Request("GET", self.http1_server.url)
            )
            self.assertEqual(b"h1", fallback.content)
            self.assertEqual("HTTP/1.1", fallback.http_version)
        finally:
            pool.close()
        self.assertTrue(pool.closed)


if __name__ == "__main__":
    unittest.main()
