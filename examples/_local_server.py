"""Small deterministic HTTP/1.1 server shared by the examples.

The examples never contact an external service unless a caller explicitly edits
these scripts to do so.  By default the server binds only to 127.0.0.1.
"""

from __future__ import annotations

import os
import ssl
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from typing import Iterator, Optional, Tuple

class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "pyohttp-example/1"
    sys_version = ""

    def do_GET(self) -> None:  # noqa: N802 - required by BaseHTTPRequestHandler
        body = f"local response {self.path}\n".encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:
        # Keep example output focused on client results.
        return


class _Server(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


@contextmanager
def local_server(
    port: int = 0,
    scheme: str = "http",
    certfile: Optional[str] = None,
    keyfile: Optional[str] = None,
) -> Iterator[Tuple[str, int]]:
    """Run a deterministic HTTP or HTTPS server in a background thread.

    HTTPS deliberately requires caller-provided certificate and key files (or
    ``PYOHTTP_EXAMPLE_CERT``/``PYOHTTP_EXAMPLE_KEY``).  Refusing to silently
    downgrade keeps examples and local benchmarks honest about TLS coverage.
    """
    scheme = scheme.lower()
    if scheme not in ("http", "https"):
        raise ValueError("scheme must be 'http' or 'https'")
    server = _Server(("127.0.0.1", port), _Handler)
    if scheme == "https":
        certfile = certfile or os.environ.get("PYOHTTP_EXAMPLE_CERT")
        keyfile = keyfile or os.environ.get("PYOHTTP_EXAMPLE_KEY")
        if not certfile or not keyfile:
            server.server_close()
            raise ValueError(
                "HTTPS fixture requires certfile and keyfile "
                "(or PYOHTTP_EXAMPLE_CERT/PYOHTTP_EXAMPLE_KEY)"
            )
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(certfile, keyfile)
        server.socket = context.wrap_socket(server.socket, server_side=True)
    thread = Thread(target=server.serve_forever, name="pyohttp-example-server")
    thread.start()
    try:
        host, bound_port = server.server_address[:2]
        yield host, bound_port
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
