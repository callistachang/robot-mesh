"""The cloud, robots and users over real connections, in one process.

These cover what the pure decisions can't, which is timing, lost connections and
cleanup. The `offset` fixture fails a test that leaves a NATS server behind.
"""

import asyncio
import socket
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, suppress
from typing import Any

import pytest
from websockets.asyncio.client import ClientConnection, connect
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

import cloud_service.main as cloud
import robot.main as robot
from cloud_service import session
from common import mesh
from common.member import Member
from common.protocol import decode, encode
from common.topology import ports_for


@asynccontextmanager
async def running_cloud() -> AsyncGenerator[str]:
    async with serve(cloud.Cloud().handle, "127.0.0.1", 0) as server:
        yield f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"


@asynccontextmanager
async def running_robot(url: str, robot_id: str = "r1") -> AsyncGenerator[None]:
    task = asyncio.create_task(robot.run(robot_id, url))
    try:
        async with operator(url) as user:
            await wait_until_listed(user, robot_id)
        yield
    finally:
        task.cancel()
        await asyncio.wait({task})


class Operator:
    """A user program without its terminal."""

    def __init__(self, ws: ClientConnection) -> None:
        self.ws = ws
        self.member = Member("user", ws)
        self.answers: asyncio.Queue[dict[str, Any]] = asyncio.Queue()

    async def listen(self) -> None:
        with suppress(ConnectionClosed):
            while True:
                message = decode(await self.ws.recv())
                match message["type"]:
                    case "start":
                        await self.member.start(message)
                    case "stop":
                        await self.member.stop(message)
                    case _:
                        self.answers.put_nowait(message)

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
            listening.cancel()
            await user.member.leave()


async def register(ws: ClientConnection, robot_id: str) -> str:
    await ws.send(encode("register", robot_id=robot_id))
    return decode(await ws.recv())["type"]


async def wait_until_listed(user: Operator, *expected: str) -> None:
    """Wait for exactly these robots, all free to be selected."""
    async with asyncio.timeout(10):
        while await user.robots() != dict.fromkeys(expected, "available"):
            await asyncio.sleep(0.01)


# Registration


def test_users_see_robots_come_and_go() -> None:
    async def scenario() -> None:
        async with running_cloud() as url, operator(url) as user:
            assert await user.robots() == {}
            async with connect(url) as polite, connect(url) as crashed:
                async with connect(url) as staying:
                    for ws, robot_id in (polite, "a"), (crashed, "b"), (staying, "c"):
                        assert await register(ws, robot_id) == "registered"
                    await wait_until_listed(user, "a", "b", "c")

                    await polite.close()
                    crashed.transport.abort()  # no goodbye, as if it lost power
                    await wait_until_listed(user, "c")

    asyncio.run(scenario())


def test_only_one_robot_can_hold_an_id() -> None:
    async def scenario() -> None:
        async with running_cloud() as url, operator(url) as user:
            async with connect(url) as one, connect(url) as two:
                replies = await asyncio.gather(register(one, "r1"), register(two, "r1"))
                assert sorted(replies) == ["error", "registered"]

                loser, owner = (one, two) if replies[0] == "error" else (two, one)
                await loser.wait_closed()
                assert await user.robots() == {"r1": "available"}  # owner undisturbed

                await owner.close()
                await wait_until_listed(user)
            async with connect(url) as successor:
                assert await register(successor, "r1") == "registered"

    asyncio.run(scenario())


def test_only_heartbeats_keep_a_robot_listed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cloud, "HEARTBEAT_TIMEOUT", 0.4)
    monkeypatch.setattr(robot, "HEARTBEAT_INTERVAL", 0.1)

    async def scenario() -> None:
        async with running_cloud() as url, operator(url) as user:
            async with connect(url) as mute, running_robot(url, "healthy"):
                await register(mute, "mute")
                for _ in range(10):  # 1 s, more than twice the timeout
                    with suppress(ConnectionClosed):  # the cloud hangs up partway
                        await mute.send(encode("list"))  # valid, but no heartbeat
                    await asyncio.sleep(0.1)
                assert await user.robots() == {"healthy": "available"}

    asyncio.run(scenario())


# Sessions


def test_only_one_of_two_users_gets_the_session(offset: int) -> None:
    async def scenario() -> None:
        async with running_cloud() as url, running_robot(url):
            async with operator(url) as one, operator(url) as two:
                answers = await asyncio.gather(
                    one.ask("connect", robot_id="r1"), two.ask("connect", robot_id="r1")
                )
                assert sorted(a["type"] for a in answers) == ["active", "error"]

    asyncio.run(scenario())


def test_a_failed_start_is_explained_and_can_be_retried(offset: int) -> None:
    async def scenario() -> None:
        async with running_cloud() as url, running_robot(url), operator(url) as user:
            for role in "player", "robot":
                port = ports_for(role, offset).monitor
                with socket.create_server((mesh.HOST, port)):
                    answer = await user.ask("connect", robot_id="r1")
                assert answer["type"] == "disconnected"
                assert f"{role} failed" in answer["reason"]

            answer = await user.ask("connect", robot_id="r1")
            assert answer["type"] == "active"

    asyncio.run(scenario())


def test_losing_a_member_frees_the_others(offset: int) -> None:
    async def scenario() -> None:
        async with running_cloud() as url, operator(url) as survivor:
            async with running_robot(url):
                async with operator(url) as vanishing:
                    answer = await vanishing.ask("connect", robot_id="r1")
                    assert answer["type"] == "active"
                    vanishing.ws.transport.abort()
                    await wait_until_listed(survivor, "r1")

                answer = await survivor.ask("connect", robot_id="r1")
                assert answer["type"] == "active"
            # The robot has now gone, in the middle of a session.
            answer = await survivor.answer()
            assert answer == {"type": "disconnected", "reason": "robot connection lost"}

    asyncio.run(scenario())


def test_a_robot_stays_busy_until_it_confirms_its_server_is_gone(offset: int) -> None:
    async def scenario() -> None:
        async with running_cloud() as url, operator(url) as user:
            async with connect(url) as slow:
                await register(slow, "r1")
                await user.ws.send(encode("connect", robot_id="r1"))
                start = decode(await slow.recv())
                await user.ws.send(encode("disconnect"))
                assert decode(await slow.recv())["type"] == "stop"
                await asyncio.sleep(0.3)  # time for a hasty cloud to move on
                assert await user.robots() == {"r1": "busy"}

                await slow.send(encode("stopped", session=start["session"]))
                assert (await user.answer())["reason"] == "user disconnected"
                await wait_until_listed(user, "r1")

    asyncio.run(scenario())


def test_a_robot_that_never_answers_cannot_hold_a_session(
    offset: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(session, "READY_TIMEOUT", 1)
    monkeypatch.setattr(session, "STOP_TIMEOUT", 0.5)

    async def scenario() -> None:
        async with running_cloud() as url, operator(url) as user:
            async with connect(url) as deaf:
                await register(deaf, "r1")
                answer = await user.ask("connect", robot_id="r1")
                assert "timed out waiting for" in answer["reason"]
                assert "robot" in answer["reason"]
                assert await user.robots() == {"r1": "available"}

    asyncio.run(scenario())
