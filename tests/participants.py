"""Real loopback participants for the integration tests."""

import asyncio
import json
import os
import socket
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, suppress
from typing import Any

from websockets.asyncio.client import ClientConnection, connect
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

import cloud_service.main as cloud
import robot.main as robot
from common import mesh
from common.channel import Channel
from common.member import Member
from common.protocol import decode, encode
from common.runtime import stop_task
from robot.simulator import FakeJetBot


@asynccontextmanager
async def running_cloud() -> AsyncGenerator[str]:
    async with serve(cloud.Cloud().handle, "127.0.0.1", 0) as server:
        yield f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"


@asynccontextmanager
async def running_robot(
    url: str, robot_id: str = "r1", jetbot: FakeJetBot | None = None
) -> AsyncGenerator[FakeJetBot]:
    jetbot = jetbot or FakeJetBot()
    task = asyncio.create_task(robot.run(robot_id, url, jetbot))
    try:
        async with operator(url) as user:
            async with asyncio.timeout(10):
                while robot_id not in await user.robots():
                    await asyncio.sleep(0.01)
        yield jetbot
    finally:
        await stop_task(task)


class Operator(Member):
    """A user program without its terminal."""

    def __init__(self, ws: ClientConnection) -> None:
        super().__init__("user", ws)
        self.sensors: asyncio.Queue[tuple[float, dict[str, Any]]] = asyncio.Queue()
        self.statuses: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.answers: asyncio.Queue[dict[str, Any]] = asyncio.Queue()

    async def listen(self) -> None:
        with suppress(ConnectionClosed):
            while True:
                message = decode(await self.ws.recv())
                await self.handle_cloud_message(message)
                if message["type"] not in ("start", "stop"):
                    self.answers.put_nowait(message)

    async def receive(self, channel: Channel, topic: str, data: bytes) -> None:
        if topic == "sensor":
            self.sensors.put_nowait(
                (asyncio.get_running_loop().time(), json.loads(data))
            )
        elif topic == "status":
            self.statuses.put_nowait(json.loads(data))

    async def command(self, **payload: str) -> dict[str, Any]:
        """Send a command over the mesh and return what Robot says about it."""
        assert self.channel is not None
        await self.channel.publish("command", payload)
        return await self.next_status()

    async def next_status(self) -> dict[str, Any]:
        while True:
            status = await asyncio.wait_for(self.statuses.get(), 5)
            if status["event"] != "joined":
                return status

    async def answer(self) -> dict[str, Any]:
        return await asyncio.wait_for(self.answers.get(), 10)

    async def ask(self, kind: str, **fields: str) -> dict[str, Any]:
        await self.ws.send(encode(kind, **fields))
        return await self.answer()

    async def robots(self) -> dict[str, str]:
        return (await self.ask("list"))["robots"]


@asynccontextmanager
async def operator(url: str) -> AsyncGenerator[Operator]:
    async with connect(url) as ws:
        user = Operator(ws)
        listening = asyncio.create_task(user.listen())
        try:
            yield user
        finally:
            await stop_task(listening)
            await user.leave_session()


async def register(ws: ClientConnection, robot_id: str) -> str:
    await ws.send(encode("register", robot_id=robot_id))
    return decode(await ws.recv())["type"]


async def wait_until_listed(user: Operator, *expected: str) -> None:
    """Wait for exactly these robots, all free to be selected."""
    async with asyncio.timeout(10):
        while await user.robots() != dict.fromkeys(expected, "available"):
            await asyncio.sleep(0.01)


async def wait_until_stopped(jetbot: FakeJetBot, seconds: float = 5) -> None:
    async with asyncio.timeout(seconds):
        while jetbot.left_motor.value or jetbot.right_motor.value:
            await asyncio.sleep(0.01)


def nats_ports_in_use() -> list[int]:
    in_use = []
    for slot in range(2):  # no test runs more sessions at once
        for role in mesh.BASE_PORTS:
            ports = mesh.ports_for(role, slot)
            for port in (ports.client, ports.route, ports.monitor):
                with socket.socket() as s:
                    if s.connect_ex((mesh.HOST, port)) == 0:
                        in_use.append(port)
    return in_use


def signal_server(role: str, number: int, robot_id: str = "r1") -> None:
    """Signal the role's newest server, found by the PID that starts its log lines."""
    lines = mesh.log_path(role, robot_id).read_text().splitlines()
    os.kill(int(lines[-1].split("]")[0].lstrip("[")), number)


@asynccontextmanager
async def connected(bot: FakeJetBot) -> AsyncGenerator[Operator]:
    async with (
        running_cloud() as url,
        running_robot(url, jetbot=bot),
        operator(url) as user,
    ):
        assert (await user.ask("connect", robot_id="r1"))["type"] == "active"
        yield user
