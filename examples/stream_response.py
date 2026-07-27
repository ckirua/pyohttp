"""Consume a chunked loopback response incrementally."""

from __future__ import annotations

import asyncio

_PARTS = (b"first chunk\n", b"second chunk\n", b"third chunk\n")


async def _serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        await reader.readuntil(b"\r\n\r\n")
        writer.write(
            b"HTTP/1.1 200 OK\r\n"
            b"Content-Type: text/plain\r\n"
            b"Transfer-Encoding: chunked\r\n"
            b"Connection: close\r\n\r\n"
        )
        for part in _PARTS:
            writer.write(f"{len(part):X}\r\n".encode("ascii") + part + b"\r\n")
            await writer.drain()
            await asyncio.sleep(0.02)
        writer.write(b"0\r\n\r\n")
        await writer.drain()
    finally:
        writer.close()
        await writer.wait_closed()


async def main() -> None:
    from pyohttp import stream

    server = await asyncio.start_server(_serve, "127.0.0.1", 0)
    try:
        port = server.sockets[0].getsockname()[1]
        response = await stream(f"http://127.0.0.1:{port}/chunks")
        received: list[bytes] = []
        try:
            print(response.status, response.http_version, response.headers)
            async for chunk in response:
                received.append(chunk)
                print("chunk:", chunk.decode().rstrip())
        finally:
            await response.aclose()

        if b"".join(received) != b"".join(_PARTS):
            raise RuntimeError("streamed body did not match the fixture body")
    finally:
        server.close()
        await server.wait_closed()


if __name__ == "__main__":
    asyncio.run(main())
