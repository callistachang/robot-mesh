"""Interactive client for finding, watching and driving a robot."""

import asyncio
import logging
import os
import sys
from typing import Any

import nats.errors
from websockets.asyncio.client import ClientConnection
from websockets.exceptions import WebSocketException

from common.member import Member, connect_to_cloud
from common.protocol import ProtocolError, decode
from common.tasks import exit_cleanly_when_told_to, until_first
from user.core import HELP, Ask, Drive, Quit, Say, describe, parse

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
    async with connect_to_cloud(cloud_url) as ws:
        print(f"Reached the cloud at {cloud_url}. {HELP}")
        member = Member("user", ws)
        answered = asyncio.Event()
        try:
            # Listen while the operator types. Whichever ends first ends the program.
            await until_first(
                _listen(ws, member, answered), _take_commands(ws, member, answered)
            )
        finally:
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
                if message["type"] == "active":
                    member.activate()
                print(describe(message), flush=True)
                answered.set()


async def _take_commands(
    ws: ClientConnection, member: Member, answered: asyncio.Event
) -> None:
    lines = watch_stdin()
    while True:
        print("> ", end="", flush=True)
        line = await lines.readline()
        match parse(line.decode(errors="replace")):
            case Quit():
                return
            case Ask(message):
                answered.clear()
                await ws.send(message)
                await answered.wait()
            case Drive(payload):
                await _drive(member, payload)
            case Say(text) if text:
                print(text)


async def _drive(member: Member, payload: dict[str, Any]) -> None:
    if member.channel is None:
        print("Error, connect to a robot first.")
        return
    try:
        await member.channel.publish("command", payload)
    except nats.errors.Error as error:
        print(f"Error, the command was not sent, {error}.")


def main() -> None:
    exit_cleanly_when_told_to()
    logging.basicConfig(level=logging.INFO, format="[%(name)s] %(message)s")
    try:
        asyncio.run(run(CLOUD_URL))
    except KeyboardInterrupt:
        print()
    except (OSError, WebSocketException, ProtocolError) as error:
        sys.exit(f"[user] lost or could not reach {CLOUD_URL}: {error}")


if __name__ == "__main__":
    main()
