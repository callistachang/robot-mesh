"""The cloud's view of robots, over real WebSocket connections."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, suppress

import pytest
from websockets.asyncio.client import ClientConnection, connect
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

import cloud_service.main as cloud
import robot.main as robot
from common.protocol import decode, encode
from user.main import list_robots


@asynccontextmanager
async def running_cloud() -> AsyncGenerator[str]:
    async with serve(cloud.Cloud().handle, "127.0.0.1", 0) as server:
        yield f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"


async def register(ws: ClientConnection, robot_id: str) -> str:
    await ws.send(encode("register", robot_id=robot_id))
    return decode(await ws.recv())["type"]


async def wait_until_listed(user: ClientConnection, expected: list[str]) -> None:
    async with asyncio.timeout(3):
        while await list_robots(user) != expected:
            await asyncio.sleep(0.01)


def test_users_see_robots_come_and_go() -> None:
    async def scenario() -> None:
        async with running_cloud() as url, connect(url) as user:
            assert await list_robots(user) == []
            async with connect(url) as polite, connect(url) as crashed:
                async with connect(url) as staying:
                    for ws, robot_id in (polite, "a"), (crashed, "b"), (staying, "c"):
                        assert await register(ws, robot_id) == "registered"
                    assert await list_robots(user) == ["a", "b", "c"]

                    await polite.close()
                    crashed.transport.abort()  # no goodbye, as if it lost power
                    await wait_until_listed(user, ["c"])

    asyncio.run(scenario())


def test_only_one_robot_can_hold_an_id() -> None:
    async def scenario() -> None:
        async with running_cloud() as url, connect(url) as user:
            async with connect(url) as one, connect(url) as two:
                replies = await asyncio.gather(register(one, "r1"), register(two, "r1"))
                assert sorted(replies) == ["error", "registered"]

                loser, owner = (one, two) if replies[0] == "error" else (two, one)
                await loser.wait_closed()
                assert await list_robots(user) == ["r1"]  # the owner is undisturbed

                await owner.close()
                await wait_until_listed(user, [])
            async with connect(url) as successor:
                assert await register(successor, "r1") == "registered"

    asyncio.run(scenario())


def test_only_heartbeats_keep_a_robot_listed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cloud, "HEARTBEAT_TIMEOUT", 0.4)
    monkeypatch.setattr(robot, "HEARTBEAT_INTERVAL", 0.1)

    async def scenario() -> None:
        async with running_cloud() as url, connect(url) as user:
            async with connect(url) as mute, connect(url) as garbled:
                await register(mute, "mute")
                await register(garbled, "garbled")
                healthy = asyncio.create_task(robot.run("healthy", url))
                await wait_until_listed(user, ["garbled", "healthy", "mute"])

                for _ in range(10):  # 1 s, more than twice the timeout
                    with suppress(ConnectionClosed):  # the cloud hangs up partway
                        await mute.send(encode("list"))  # valid, but no heartbeat
                    await garbled.send("{")
                    await garbled.send(encode("heartbeat"))
                    await asyncio.sleep(0.1)
                assert await list_robots(user) == ["garbled", "healthy"]

                healthy.cancel()
                await asyncio.gather(healthy, return_exceptions=True)

    asyncio.run(scenario())
