"""Time how long it takes to send Robot a command and hear that it was done.

Needs the cloud and a robot running, and nobody else connected to it.
"""

import asyncio
import json
import math
import os
import platform
import sys
import time

from websockets.asyncio.client import ClientConnection
from websockets.exceptions import WebSocketException

from common.channel import Channel
from common.member import Member
from common.protocol import ProtocolError, decode, encode
from common.runtime import ROBOT_ID, connect_cloud, install_signal_handlers

COMMANDS = int(os.getenv("BENCH_COMMANDS", "100"))
WARMUP = 10  # sent first and not counted
TIMEOUT = 2.0  # seconds per command


class BenchmarkError(RuntimeError):
    """The benchmark could not run."""


class Timer(Member):
    """Joins a session as the user, times its commands, then disconnects."""

    def __init__(self, ws: ClientConnection) -> None:
        super().__init__("user", ws)
        self.times: list[float] = []  # milliseconds
        self.timeouts = 0
        self.finished = False
        self.replies: asyncio.Queue[tuple[str, int]] = asyncio.Queue()

    async def run_while_active(self, channel: Channel) -> None:
        for number in range(WARMUP):
            await self.time_command(channel, f"warmup-{number}")
        for number in range(COMMANDS):
            took = await self.time_command(channel, f"bench-{number}")
            if took is None:
                self.timeouts += 1
            else:
                self.times.append(took)
        self.finished = True
        await self.ws.send(encode("disconnect"))

    async def time_command(self, channel: Channel, command_id: str) -> float | None:
        """Milliseconds until Robot confirms a `stop`, or None if it never does."""
        started_at = time.perf_counter_ns()
        await channel.publish("command", {"command": "stop", "id": command_id})
        try:
            reply = self.wait_for_reply(command_id)
            arrived_at = await asyncio.wait_for(reply, TIMEOUT)
        except TimeoutError:
            return None
        return (arrived_at - started_at) / 1_000_000

    async def wait_for_reply(self, command_id: str) -> int:
        while True:
            reply_id, arrived_at = await self.replies.get()
            if reply_id == command_id:  # not a late reply to an earlier command
                return arrived_at

    async def receive(self, channel: Channel, topic: str, data: bytes) -> None:
        now = time.perf_counter_ns()
        if topic != "status":
            return
        status = json.loads(data)
        if (
            status.get("source") == "robot"
            and status.get("event") == "executed"
            and "id" in status
        ):
            self.replies.put_nowait((status["id"], now))


def percentile(times: list[float], percent: int) -> float:
    """The time that `percent` of the commands were at least as fast as."""
    position = math.ceil(len(times) * percent / 100)
    return sorted(times)[position - 1]


def report(times: list[float], timeouts: int) -> str:
    lines = [
        "Command to confirmed execution, one at a time",
        f"attempts   {len(times) + timeouts}",
        f"confirmed  {len(times)}",
        f"timeouts   {timeouts}",
    ]
    if times:
        lines += [
            f"p50        {percentile(times, 50):.2f} ms",
            f"p95        {percentile(times, 95):.2f} ms",
            f"max        {max(times):.2f} ms",
        ]
    return "\n".join(lines)


async def run() -> Timer:
    async with connect_cloud() as ws:
        timer = Timer(ws)
        await ws.send(encode("connect", robot_id=ROBOT_ID))
        try:
            while True:
                message = decode(await ws.recv())
                await timer.handle_cloud_message(message)
                if message["type"] == "error":
                    raise BenchmarkError(message["message"])
                if message["type"] == "disconnected":
                    if not timer.finished:
                        raise BenchmarkError(f"session ended, {message['reason']}")
                    return timer
        finally:
            await timer.leave_session()


if __name__ == "__main__":
    install_signal_handlers()
    try:
        timer = asyncio.run(run())
    except KeyboardInterrupt:
        sys.exit("[benchmark] stopped early, no results")
    except (BenchmarkError, OSError, WebSocketException, ProtocolError) as error:
        sys.exit(f"[benchmark] {error}")
    print(report(timer.times, timer.timeouts))
    print(f"measured on {platform.platform()}, Python {platform.python_version()}")
    if not timer.times:
        sys.exit("[benchmark] Robot never confirmed a command")
