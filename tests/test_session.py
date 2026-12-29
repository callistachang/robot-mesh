"""Cloud registration, session ownership and broker recovery."""

import asyncio
import signal
import socket
from contextlib import suppress

import pytest
from websockets.asyncio.client import connect
from websockets.asyncio.server import ServerConnection, serve
from websockets.exceptions import ConnectionClosed

import cloud_service.main as cloud
import robot.main as robot
from cloud_service import player, session
from common import mesh
from common.protocol import decode, encode
from common.runtime import stop_task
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


def test_only_heartbeats_keep_a_robot_listed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cloud, "HEARTBEAT_TIMEOUT", 0.4)
    monkeypatch.setattr(robot, "HEARTBEAT_INTERVAL", 0.1)

    async def scenario() -> None:
        async with running_cloud() as url, operator(url) as user:
            async with connect(url) as mute, connect(url) as garbled:
                await register(mute, "mute")
                await register(garbled, "garbled")
                async with running_robot(url, "healthy"):
                    for _ in range(10):  # 1 s, more than twice the timeout
                        with suppress(ConnectionClosed):  # the cloud hangs up partway
                            await mute.send(encode("list"))  # valid, but no heartbeat
                        await garbled.send("{")
                        await garbled.send(encode("heartbeat"))
                        await asyncio.sleep(0.1)
                    robots = await user.robots()
                    assert list(robots) == ["garbled", "healthy"]

    asyncio.run(scenario())


# Sessions


def test_requests_that_make_no_sense_are_explained(nats_ports: None) -> None:
    async def scenario() -> None:
        async with running_cloud() as url, running_robot(url):
            async with operator(url) as user, operator(url) as other:
                assert (
                    "no robot" in (await user.ask("connect", robot_id="r9"))["message"]
                )
                assert "not connected" in (await user.ask("disconnect"))["message"]
                assert "unknown message" in (await user.ask("dance"))["message"]
                await user.ws.send("{")
                assert "not JSON" in (await user.answer())["message"]

                await user.ask("connect", robot_id="r1")
                assert "not connected" in (await other.ask("disconnect"))["message"]
                assert await user.robots() == {"r1": "busy"}  # still in its session

    asyncio.run(scenario())


def test_no_robot_is_called_available_while_a_connect_would_be_refused(
    nats_ports: None,
) -> None:
    async def scenario() -> None:
        async with running_cloud() as url, running_robot(url), operator(url) as user:
            async with connect(url) as idle, operator(url) as other:
                await register(idle, "r2")
                await user.ask("connect", robot_id="r1")
                assert await other.robots() == {"r1": "busy", "r2": "unavailable"}
                refusal = await other.ask("connect", robot_id="r2")
                assert "busy with a session on r1" in refusal["message"]

                await user.ask("disconnect")
                await wait_until_listed(other, "r1", "r2")

    asyncio.run(scenario())


def test_only_one_of_two_users_gets_the_session(nats_ports: None) -> None:
    async def scenario() -> None:
        async with running_cloud() as url, running_robot(url):
            async with operator(url) as one, operator(url) as two:
                answers = await asyncio.gather(
                    one.ask("connect", robot_id="r1"), two.ask("connect", robot_id="r1")
                )
                assert sorted(a["type"] for a in answers) == ["active", "error"]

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
                port = mesh.PORTS[role].monitor
                with socket.create_server((mesh.HOST, port)):
                    answer = await user.ask("connect", robot_id="r1")
                assert answer["type"] == "disconnected"
                assert f"{role} failed" in answer["reason"]

            answer = await user.ask("connect", robot_id="r1")
            assert answer["type"] == "active"

    asyncio.run(scenario())


def test_losing_a_member_frees_the_others(nats_ports: None) -> None:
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


def test_a_robot_stays_busy_until_it_confirms_its_server_is_gone(
    nats_ports: None,
) -> None:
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
    nats_ports: None, monkeypatch: pytest.MonkeyPatch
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


# Failures while handling a message


def test_a_bug_in_player_ends_the_session(
    nats_ports: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def scenario() -> None:
        async with running_cloud() as url, running_robot(url), operator(url) as user:
            with monkeypatch.context() as patch:
                patch.setattr(player, "process", lambda data, threshold: 1 / 0)
                await user.ask("connect", robot_id="r1")
                answer = await user.answer()
                assert answer["reason"] == "player failed, division by zero"
            assert (await user.ask("connect", robot_id="r1"))["type"] == "active"

    asyncio.run(scenario())


# Breaking things in the middle of a session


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


def test_a_robot_is_patient_with_a_cloud_that_still_remembers_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """After a dropped connection the old registration can linger for a while."""
    monkeypatch.setattr(robot, "RECONNECT_DELAY", 0.05)
    answers = [encode("registered"), encode("error", message="already registered")] * 2

    async def scenario() -> None:
        third_welcome = asyncio.Event()

        async def forgetful_cloud(ws: ServerConnection) -> None:
            await ws.recv()
            if not answers:
                third_welcome.set()
            await ws.send(answers.pop(0) if answers else encode("registered"))

        async with serve(forgetful_cloud, "127.0.0.1", 0) as server:
            url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
            task = asyncio.create_task(robot.run("r1", url, FakeJetBot()))
            await asyncio.wait_for(third_welcome.wait(), 5)
            await stop_task(task)

    asyncio.run(scenario())
