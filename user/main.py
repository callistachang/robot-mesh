"""Interactive command line for finding, watching and driving a robot."""

import asyncio
import logging
import os
import sys

import nats.errors
from websockets.exceptions import WebSocketException

from common.member import Member
from common.protocol import ProtocolError, decode, encode
from common.runtime import (
    CLOUD_URL,
    connect_cloud,
    install_signal_handlers,
    stop_task,
)

HELP = "Commands: list, connect ROBOT_ID, forward, stop, disconnect, quit"


def read_keyboard() -> asyncio.StreamReader:
    """Read typed lines without blocking, unlike `input()`.

    Sensor readings have to keep printing while the operator types.
    """
    lines = asyncio.StreamReader()
    loop = asyncio.get_running_loop()
    stdin = sys.stdin.fileno()

    def on_input() -> None:
        data = os.read(stdin, 4096)
        if data:
            lines.feed_data(data)
        else:  # Ctrl+D
            loop.remove_reader(stdin)
            lines.feed_eof()

    loop.add_reader(stdin, on_input)
    return lines


async def show_cloud_messages(user: Member, answered: asyncio.Event) -> None:
    while True:
        message = decode(await user.ws.recv())
        await user.handle_cloud_message(message)
        match message["type"]:
            case "robots":
                for robot_id, status in message["robots"].items():
                    print(robot_id, status)
                if not message["robots"]:
                    print("No robots connected.")
            case "active":
                robot_id = message["robot_id"]
                print(f"Connected to {robot_id}. All three servers are linked.")
                answered.set()
            case "disconnected":
                print(f"Session over, {message['reason']}.")
                answered.set()
            case "error":
                print(f"Error, {message['message']}.")
                answered.set()
        sys.stdout.flush()


async def run_typed_commands(user: Member, answered: asyncio.Event) -> None:
    lines = read_keyboard()
    while True:
        print("> ", end="", flush=True)
        line = await lines.readline()
        if not line:
            return
        match line.decode(errors="replace").split():
            case ["quit"]:
                return
            case ["list"]:
                await user.ws.send(encode("list"))
            case ["connect", robot_id]:
                answered.clear()
                await user.ws.send(encode("connect", robot_id=robot_id))
                await answered.wait()  # no other command makes sense until then
            case ["disconnect"]:
                await user.ws.send(encode("disconnect"))
            case ["forward" | "stop" as command]:
                await send_command(user, command)
            case []:
                continue
            case _:
                print(f"Unknown command. {HELP}")


async def send_command(user: Member, command: str) -> None:
    if user.channel is None:
        print("Error, connect to a robot first.")
        return
    try:
        await user.channel.publish("command", {"command": command})
    except nats.errors.Error as error:
        print(f"Error, the command was not sent, {error}.")


async def run() -> None:
    async with connect_cloud() as ws:
        print(f"Reached the cloud at {CLOUD_URL}. {HELP}")
        user = Member("user", ws)
        answered = asyncio.Event()  # set when the cloud has replied to `connect`
        showing = asyncio.create_task(show_cloud_messages(user, answered))
        typing = asyncio.create_task(run_typed_commands(user, answered))
        try:
            # Ends when the operator quits or the cloud connection is lost.
            done, _ = await asyncio.wait(
                [showing, typing], return_when=asyncio.FIRST_COMPLETED
            )
            for task in done:
                task.result()  # raises the error, if there was one
        finally:
            await stop_task(showing)
            await stop_task(typing)
            await user.leave_session()


if __name__ == "__main__":
    install_signal_handlers()
    logging.basicConfig(level=logging.INFO, format="[%(name)s] %(message)s")
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        print()
    except (OSError, WebSocketException, ProtocolError) as error:
        sys.exit(f"[user] lost or could not reach {CLOUD_URL}: {error}")
