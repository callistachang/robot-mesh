"""Interactive client for finding robots."""

import asyncio
import os
import sys

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import WebSocketException

from common.protocol import ProtocolError, decode, encode

CLOUD_URL = os.getenv("CLOUD_URL", "ws://127.0.0.1:8000")
HELP = "Commands: list, quit"


def watch_stdin() -> asyncio.StreamReader:
    """Let the event loop read typed lines, so waiting for input blocks nothing."""
    loop = asyncio.get_running_loop()
    stdin = sys.stdin.fileno()
    lines = asyncio.StreamReader()

    def on_readable() -> None:
        if data := os.read(stdin, 4096):
            lines.feed_data(data)
        else:
            loop.remove_reader(stdin)
            lines.feed_eof()

    loop.add_reader(stdin, on_readable)
    return lines


async def list_robots(ws: ClientConnection) -> list[str]:
    await ws.send(encode("list"))
    reply = decode(await ws.recv())
    if reply["type"] != "robots":
        raise ProtocolError(reply.get("message", "unexpected reply to list"))
    return reply["robots"]


async def run(cloud_url: str) -> None:
    async with connect(cloud_url) as ws:
        print(f"Connected to {cloud_url}. {HELP}")
        lines = watch_stdin()
        while True:
            print("> ", end="", flush=True)
            line = await lines.readline()
            if not line:  # end of input, such as Ctrl+D
                return
            match line.decode(errors="replace").split():
                case []:
                    pass
                case ["list"]:
                    robots = await list_robots(ws)
                    print("\n".join(robots) if robots else "No robots connected.")
                case ["quit"]:
                    return
                case _:
                    print(f"Unknown command. {HELP}")


def main() -> None:
    try:
        asyncio.run(run(CLOUD_URL))
    except KeyboardInterrupt:
        print()
    except (OSError, WebSocketException, ProtocolError) as error:
        sys.exit(f"[user] lost or could not reach {CLOUD_URL}: {error}")


if __name__ == "__main__":
    main()
