"""Exchange text, bytes, and a ping with a local WebSocket echo server."""

from __future__ import annotations

import argparse
import asyncio
from typing import Any


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--message", default="hello from pyohttp")
    return parser.parse_args()


async def _echo(socket: Any) -> None:
    async for message in socket:
        await socket.send(message)


async def main() -> None:
    try:
        from websockets.asyncio.server import serve
    except ImportError as error:
        raise SystemExit('install the development fixtures with: pip install -e ".[dev]"') from error

    from pyohttp import websocket

    args = _arguments()
    async with serve(
        _echo,
        "127.0.0.1",
        0,
        subprotocols=["pyohttp-example"],
    ) as server:
        port = server.sockets[0].getsockname()[1]
        socket = await websocket(
            f"ws://127.0.0.1:{port}/echo",
            subprotocols=("pyohttp-example",),
            timeout=5.0,
        )
        async with socket:
            await socket.send_text(args.message)
            text_reply = await socket.recv()
            await socket.send_bytes(b"binary payload")
            binary_reply = await socket.recv()
            await socket.ping(b"health")

            if text_reply != args.message or binary_reply != b"binary payload":
                raise RuntimeError("echoed WebSocket messages did not match")
            print("text:", text_reply)
            print("bytes:", binary_reply)
            print("subprotocol:", socket.subprotocol)
            print("response headers:", socket.response_headers)

    if not socket.closed:
        raise RuntimeError("WebSocket context manager did not close the connection")


if __name__ == "__main__":
    asyncio.run(main())
