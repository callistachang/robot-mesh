"""Registration, sessions, and recovering when a server fails."""

import asyncio
import signal
import socket

import pytest
from websockets.asyncio.client import connect

import cloud_service.main as cloud
import robot.main as robot
from common import mesh
from robot.simulator import FakeJetBot
from tests.participants import (
    connected,
    operator,
    register,
    running_cloud,
    running_robot,
    signal_server,
    wait_until_listed,
    wait_until_stopped,
)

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


def test_a_robot_without_heartbeats_is_removed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cloud, "HEARTBEAT_TIMEOUT", 0.4)
    monkeypatch.setattr(robot, "HEARTBEAT_INTERVAL", 0.1)

    async def scenario() -> None:
        async with running_cloud() as url, operator(url) as user:
            async with connect(url) as silent, running_robot(url, "healthy"):
                await register(silent, "silent")
                await asyncio.wait_for(silent.wait_closed(), 5)  # the cloud hangs up
                assert await user.robots() == {"healthy": "available"}

    asyncio.run(scenario())


# Sessions


def test_only_one_of_two_users_gets_the_robot(nats_ports: None) -> None:
    async def scenario() -> None:
        async with running_cloud() as url, running_robot(url):
            async with operator(url) as one, operator(url) as two:
                answers = await asyncio.gather(
                    one.ask("connect", robot_id="r1"), two.ask("connect", robot_id="r1")
                )
                assert sorted(a["type"] for a in answers) == ["active", "error"]

    asyncio.run(scenario())


def test_each_robot_has_its_own_session_and_player(nats_ports: None) -> None:
    async def scenario() -> None:
        async with (
            running_cloud() as url,
            running_robot(url, "r1") as first,
            running_robot(url, "r2") as second,
            operator(url) as one,
            operator(url) as two,
        ):
            # Together, so that both sessions start at the same moment.
            answers = await asyncio.gather(
                one.ask("connect", robot_id="r1"), two.ask("connect", robot_id="r2")
            )
            assert [answer["type"] for answer in answers] == ["active", "active"]
            assert await one.robots() == {"r1": "busy", "r2": "busy"}
            answer = await one.ask("connect", robot_id="r2")
            assert "your session with r1 is still open" in answer["message"]

            # A command only reaches the robot that its user selected.
            assert (await two.command(command="forward"))["event"] == "executed"
            assert (first.left_motor.value, second.left_motor.value) == (0, 1)
            while not one.statuses.empty():
                assert one.statuses.get_nowait()["event"] == "joined"

            # One session failing leaves the other one running.
            signal_server("player", signal.SIGKILL, "r1")
            assert "player failed" in (await one.answer())["reason"]
            assert await one.robots() == {"r1": "available", "r2": "busy"}
            assert second.left_motor.value == 1
            assert (await two.command(command="stop"))["event"] == "executed"

            # And the freed ports can be used again next to it.
            assert (await one.ask("connect", robot_id="r1"))["type"] == "active"
            assert (await one.command(command="forward"))["event"] == "executed"
            assert (first.left_motor.value, second.left_motor.value) == (1, 0)

    asyncio.run(scenario())


def test_a_failed_start_is_explained_and_can_be_retried(
    nats_ports: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def scenario() -> None:
        async with running_cloud() as url, running_robot(url), operator(url) as user:
            with monkeypatch.context() as patch:
                patch.setattr(mesh, "NATS_BIN", "no-such-program")
                answer = await user.ask("connect", robot_id="r1")
            assert "player failed" in answer["reason"]
            assert "no-such-program" in answer["reason"]

            for role in "player", "robot":
                port = mesh.ports_for(role, 0).monitor
                with socket.create_server((mesh.HOST, port)):
                    answer = await user.ask("connect", robot_id="r1")
                assert answer["type"] == "disconnected"
                assert f"{role} failed" in answer["reason"]

            answer = await user.ask("connect", robot_id="r1")
            assert answer["type"] == "active"

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "role, number, reason",
    [
        ("player", signal.SIGKILL, "player failed"),
        ("robot", signal.SIGKILL, "robot failed"),
        ("user", signal.SIGKILL, "user failed"),
        ("robot", signal.SIGSTOP, "failed"),  # any side may notice the silence first
    ],
)
def test_a_broken_server_ends_the_session_and_the_next_one_works(
    role: str,
    number: int,
    reason: str,
    nats_ports: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(mesh, "HEALTH_INTERVAL", 0.2)
    monkeypatch.setattr(mesh, "SHUTDOWN_TIMEOUT", 0.5)

    async def scenario() -> None:
        jetbot = FakeJetBot()
        async with connected(jetbot) as user:
            await user.command(command="forward")
            signal_server(role, number)
            await wait_until_stopped(jetbot)
            answer = await user.answer()
            assert answer["type"] == "disconnected" and reason in answer["reason"]

            assert (await user.ask("connect", robot_id="r1"))["type"] == "active"
            assert (await user.command(command="stop"))["event"] == "executed"

    asyncio.run(scenario())
