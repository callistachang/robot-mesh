"""Interactive client for finding a robot and joining a session with it."""

import asyncio
import logging
import os
import sys

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import WebSocketException

from common.member import Member
from common.protocol import ProtocolError, decode
from user.core import HELP, describe, to_request

CLOUD_URL = os.getenv("CLOUD_URL", "ws://127.0.0.1:8000")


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


async def run(cloud_url: str) -> None:
    async with connect(cloud_url) as ws:
        print(f"Reached the cloud at {cloud_url}. {HELP}")
        member = Member("user", ws)
        answered = asyncio.Event()
        # Listen while the operator types. Whichever finishes first ends the program.
        listening = asyncio.create_task(_listen(ws, member, answered))
        typing = asyncio.create_task(_take_commands(ws, answered))
        try:
            done, _ = await asyncio.wait(
                {listening, typing}, return_when=asyncio.FIRST_COMPLETED
            )
            for task in done:
                task.result()  # raises if the connection was lost
        finally:
            listening.cancel()
            typing.cancel()
            await member.leave()


async def _listen(
    ws: ClientConnection, member: Member, answered: asyncio.Event
) -> None:
    while True:
        message = decode(await ws.recv())
        match message["type"]:
            case "start":
                await member.start(message)
            case "stop":
                await member.stop(message)
            case _:
                print(describe(message), flush=True)
                answered.set()


async def _take_commands(ws: ClientConnection, answered: asyncio.Event) -> None:
    lines = watch_stdin()
    while True:
        print("> ", end="", flush=True)
        line = (await lines.readline()).decode(errors="replace")
        if not line or line.split() == ["quit"]:  # no line at all means Ctrl+D
            return
        if request := to_request(line):
            answered.clear()
            await ws.send(request)
            await answered.wait()
        elif line.strip():
            print(f"Unknown command. {HELP}")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="[user] %(message)s")
    try:
        asyncio.run(run(CLOUD_URL))
    except KeyboardInterrupt:
        print()
    except (OSError, WebSocketException, ProtocolError) as error:
        sys.exit(f"[user] lost or could not reach {CLOUD_URL}: {error}")


if __name__ == "__main__":
    main()
