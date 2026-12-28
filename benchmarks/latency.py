"""Time how long it takes to send Robot a command and hear that it was done.

Needs the cloud and a robot running, and nobody else connected to it.
"""

import asyncio
import json
import math
import os
import platform
import signal
import sys
import time
from dataclasses import dataclass, field

from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

from common.channel import Channel
from common.member import Member
from common.protocol import KEEPALIVE, ProtocolError, decode, encode

CLOUD_URL = os.getenv("CLOUD_URL", "ws://127.0.0.1:8000")
ROBOT_ID = os.getenv("ROBOT_ID", "r1")
COMMANDS = int(os.getenv("BENCH_COMMANDS", "100"))
WARMUP = 10  # sent first and not counted
TIMEOUT = float(os.getenv("BENCH_TIMEOUT", "2"))  # seconds per command


class BenchmarkError(RuntimeError):
    """The benchmark could not run."""


@dataclass
class Timer(Member):
    """Joins a session as the user, times its commands, then disconnects."""

    times: list[float] = field(default_factory=list)  # milliseconds
    timeouts: int = 0
    finished: bool = False
    waiting_for: str = ""
    arrived_at: int = 0
    arrived: asyncio.Event = field(default_factory=asyncio.Event)

    async def work(self, channel: Channel) -> None:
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
        await super().work(channel)  # stay until the cloud has ended the session

    async def time_command(self, channel: Channel, command_id: str) -> float | None:
        """Milliseconds until Robot confirms a `stop`, or None if it never does."""
        self.waiting_for = command_id
        self.arrived.clear()
        started_at = time.perf_counter_ns()
        await channel.publish("command", {"command": "stop", "id": command_id})
        try:
            await asyncio.wait_for(self.arrived.wait(), TIMEOUT)
        except TimeoutError:
            return None
        return (self.arrived_at - started_at) / 1_000_000

    async def receive(self, channel: Channel, topic: str, data: bytes) -> None:
        now = time.perf_counter_ns()
        if topic != "status":
            return
        status = json.loads(data)
        # The ID matters. A late answer must not count for the next command.
        if status["event"] == "executed" and status.get("id") == self.waiting_for:
            self.arrived_at = now
            self.arrived.set()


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
    async with connect(
        CLOUD_URL,
        ping_interval=KEEPALIVE,
        ping_timeout=KEEPALIVE,
        close_timeout=KEEPALIVE,
    ) as ws:
        timer = Timer("user", ws)
        await ws.send(encode("connect", robot_id=ROBOT_ID))
        try:
            while True:
                message = decode(await ws.recv())
                match message["type"]:
                    case "start":
                        await timer.start(message)
                    case "active":
                        timer.activate()
                    case "stop":
                        await timer.stop(message)
                    case "error":
                        raise BenchmarkError(message["message"])
                    case "disconnected" if timer.finished:
                        return timer
                    case "disconnected":
                        raise BenchmarkError(f"session ended, {message['reason']}")
        finally:
            await timer.leave()


def main() -> None:
    # `kill` should clean up just like Ctrl+C, as it does for the other programs.
    signal.signal(signal.SIGINT, signal.default_int_handler)
    signal.signal(signal.SIGTERM, lambda *_: signal.raise_signal(signal.SIGINT))
    signal.signal(signal.SIGHUP, lambda *_: signal.raise_signal(signal.SIGINT))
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


if __name__ == "__main__":
    main()
