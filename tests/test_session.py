"""The cloud, robots and users over real connections, in one process.

These cover what the pure decisions can't, which is timing, lost connections and
cleanup. The `nats_ports` fixture fails a test that leaves a NATS server behind.
"""

import asyncio
import json
import logging
import os
import signal
import socket
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from dataclasses import dataclass, field
from typing import Any

import nats
import pytest
from websockets.asyncio.client import ClientConnection, connect
from websockets.asyncio.server import ServerConnection, serve
from websockets.exceptions import ConnectionClosed

import cloud_service.main as cloud
import robot.main as robot
from cloud_service import player, session
from common import mesh
from common.channel import Channel, open_channel
from common.member import Member
from common.protocol import decode, encode
from robot.simulator import FakeJetBot


def ignore_failure(error: Exception) -> None:
    """For a test's own channel. The log has the error, and the test's wait runs out."""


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
        task.cancel()
        await asyncio.wait({task})


class Operator(Member):
    """A user program without its terminal."""

    def __init__(self, ws: ClientConnection) -> None:
        super().__init__("user", ws)
        self.ws = ws
        self.statuses: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.answers: asyncio.Queue[dict[str, Any]] = asyncio.Queue()

    async def listen(self) -> None:
        with suppress(ConnectionClosed):
            while True:
                message = decode(await self.ws.recv())
                match message["type"]:
                    case "start":
                        await self.start(message)
                    case "stop":
                        await self.stop(message)
                    case _:
                        if message["type"] == "active":
                            self.activate()
                        self.answers.put_nowait(message)

    async def receive(self, channel: Channel, topic: str, data: bytes) -> None:
        if topic == "status":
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
            listening.cancel()
            await user.leave()


async def register(ws: ClientConnection, robot_id: str) -> str:
    await ws.send(encode("register", robot_id=robot_id))
    return decode(await ws.recv())["type"]


async def wait_until_listed(user: Operator, *expected: str) -> None:
    """Wait for exactly these robots, all free to be selected."""
    async with asyncio.timeout(10):
        while await user.robots() != dict.fromkeys(expected, "available"):
            await asyncio.sleep(0.01)


async def wait_until_only_listed(user: Operator, *expected: str) -> None:
    """Wait for exactly these robots, whether or not they are free."""
    async with asyncio.timeout(10):
        while list(await user.robots()) != list(expected):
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


def test_a_robot_stays_busy_until_it_confirms_its_server_is_gone(nats_ports: None) -> None:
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
                assert "robot never confirmed stopping" in answer["reason"]
                assert await user.robots() == {"r1": "available"}

    asyncio.run(scenario())


def test_only_a_sessions_own_connections_can_report_on_it(nats_ports: None) -> None:
    """Knowing the session's ID is not enough."""

    async def scenario() -> None:
        async with running_cloud() as url, operator(url) as user:
            async with connect(url) as r1, connect(url) as r2, operator(url) as other:
                await register(r1, "r1")
                await register(r2, "r2")
                await user.ws.send(encode("connect", robot_id="r1"))
                session_id = decode(await r1.recv())["session"]

                async def interfere(kind: str) -> None:
                    report = encode(kind, session=session_id, reason="sabotage")
                    await r2.send(report)
                    await other.ws.send(report)

                await interfere("failed")
                # Once the cloud has answered these, it has read the reports too.
                await other.robots()
                await r2.close()
                await wait_until_only_listed(other, "r1")
                await user.ws.send(encode("disconnect"))
                assert decode(await r1.recv())["type"] == "stop"
                await r1.send(encode("stopped", session=session_id))
                assert (await user.answer())["reason"] == "user disconnected"

    asyncio.run(scenario())


def test_the_user_is_told_only_once_the_robot_accepts_commands(nats_ports: None) -> None:
    async def scenario() -> None:
        async with running_cloud() as url, operator(url) as user, connect(url) as ws:
            await register(ws, "r1")
            slow = Member("robot", ws)
            await user.ws.send(encode("connect", robot_id="r1"))
            await slow.start(start := decode(await ws.recv()))
            assert decode(await ws.recv())["type"] == "active"

            # The cloud answers in order, so an early "active" would come first.
            assert (await user.ask("list"))["type"] == "robots"
            await ws.send(encode("accepting", session=start["session"]))
            assert (await user.answer())["type"] == "active"
            await slow.leave()

    asyncio.run(scenario())


# Driving


def test_commands_move_the_motors_and_are_confirmed(nats_ports: None) -> None:
    async def scenario() -> None:
        async with running_cloud() as url, running_robot(url) as jetbot:
            async with operator(url) as user:
                await user.ask("connect", robot_id="r1")

                done = {"source": "robot", "event": "executed", "command": "forward"}
                assert await user.command(command="forward") == done
                assert (jetbot.left_motor.value, jetbot.right_motor.value) == (1, 1)

                status = await user.command(command="fly", id="7")
                assert (status["event"], status["id"]) == ("rejected", "7")
                assert jetbot.left_motor.value == 1  # still doing as last told

                status = await user.command(command="stop", id="8")
                assert (status["event"], status["id"]) == ("executed", "8")
                assert (jetbot.left_motor.value, jetbot.right_motor.value) == (0, 0)

    asyncio.run(scenario())


QUEUED = 20_000


@dataclass
class LoggingJetBot(FakeJetBot):
    calls: list[str] = field(default_factory=list)

    def forward(self, speed: float = 1.0) -> None:
        super().forward(speed)
        self.calls.append("forward")

    def stop(self) -> None:
        super().stop()
        self.calls.append("stop")


async def wait_until_stopped(jetbot: FakeJetBot, seconds: float = 5) -> None:
    async with asyncio.timeout(seconds):
        while jetbot.left_motor.value or jetbot.right_motor.value:
            await asyncio.sleep(0.01)


@pytest.mark.parametrize("ending", ["disconnect", "user vanishes", "cloud vanishes"])
def test_the_robot_never_drives_on_without_a_session(ending: str, nats_ports: None) -> None:
    jetbot = LoggingJetBot()

    async def scenario() -> None:
        async with AsyncExitStack() as cloud_process:
            url = await cloud_process.enter_async_context(running_cloud())
            async with running_robot(url, jetbot=jetbot), operator(url) as user:
                await user.ask("connect", robot_id="r1")
                await user.command(command="forward")

                # Leave Robot a queue of commands it can't finish before the end.
                assert user.channel is not None
                for _ in range(QUEUED):
                    await user.channel.publish("command", {"command": "forward"})
                if ending == "disconnect":
                    await user.ask("disconnect")
                elif ending == "user vanishes":
                    user.ws.transport.abort()
                else:
                    await cloud_process.aclose()

                async with asyncio.timeout(5):
                    while "stop" not in jetbot.calls:
                        await asyncio.sleep(0.01)
                await asyncio.sleep(0.2)  # time for a late command to slip through
                assert len(jetbot.calls) < QUEUED  # the queue really was cut short
                assert jetbot.calls[-1] == "stop"
                assert (jetbot.left_motor.value, jetbot.right_motor.value) == (0, 0)

    asyncio.run(scenario())


def test_no_command_starts_the_motors_once_the_robot_is_leaving(
    nats_ports: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    jetbot = LoggingJetBot()
    leave = robot.RobotMember.leave

    async def noted_leave(member: robot.RobotMember) -> None:
        jetbot.calls.append("leaving")
        await leave(member)

    monkeypatch.setattr(robot.RobotMember, "leave", noted_leave)

    async def scenario() -> None:
        async with running_cloud() as url, running_robot(url, jetbot=jetbot):
            async with operator(url) as user:
                await user.ask("connect", robot_id="r1")
                await user.command(command="forward")
                assert user.channel is not None
                for _ in range(QUEUED):
                    await user.channel.publish("command", {"command": "forward"})
                jetbot.calls.clear()  # the next "leaving" is the end of this session
                async with asyncio.timeout(5):
                    while not jetbot.calls:  # until Robot is working through the queue
                        await asyncio.sleep(0)
                await user.ask("disconnect")
                left = jetbot.calls.index("leaving")
                assert left < QUEUED  # the queue really was cut short
                assert jetbot.calls[left:] == ["leaving", "stop"]

    asyncio.run(scenario())


class BrokenSensor(FakeJetBot):
    def read_sensor(self) -> float:
        if self.readings_taken == 2:
            raise RuntimeError("sensor unplugged")
        return super().read_sensor()


class BrokenMotor(FakeJetBot):
    def forward(self, speed: float = 1.0) -> None:
        self.left_motor.value = speed
        raise RuntimeError("right motor stuck")


def test_a_failing_sensor_stops_the_robot_and_ends_the_session(
    nats_ports: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(robot, "SENSOR_INTERVAL", 0.2)

    async def scenario() -> None:
        async with running_cloud() as url, operator(url) as user:
            async with running_robot(url, jetbot=BrokenSensor()) as jetbot:
                await user.ask("connect", robot_id="r1")
                await user.command(command="forward")
                answer = await user.answer()
                assert answer["reason"] == "robot failed, sensor unplugged"
                assert (jetbot.left_motor.value, jetbot.right_motor.value) == (0, 0)

    asyncio.run(scenario())


def test_a_failing_motor_stops_the_robot_and_is_reported(nats_ports: None) -> None:
    async def scenario() -> None:
        async with running_cloud() as url, operator(url) as user:
            async with running_robot(url, jetbot=BrokenMotor()) as jetbot:
                await user.ask("connect", robot_id="r1")
                status = await user.command(command="forward", id="1")
                assert (status["event"], status["id"]) == ("failed", "1")
                assert status["reason"] == "right motor stuck"
                assert (jetbot.left_motor.value, jetbot.right_motor.value) == (0, 0)
                assert (await user.command(command="stop"))["event"] == "executed"

    asyncio.run(scenario())


@dataclass
class FaultyJetBot(LoggingJetBot):
    """Any call named in `broken` fails, and then the motors do not obey it."""

    broken: set[str] = field(default_factory=set)

    def forward(self, speed: float = 1.0) -> None:
        if "forward" in self.broken:
            self.calls.append("forward")
            self.left_motor.value = speed  # and the right one never started
            raise RuntimeError("right motor stuck")
        super().forward(speed)

    def stop(self) -> None:
        if "stop" in self.broken:
            self.calls.append("stop")
            raise RuntimeError("motor bus down")
        super().stop()


@pytest.mark.parametrize(
    "command, broken, causes",
    [
        ("forward", {"forward", "stop"}, ["right motor stuck", "motor bus down"]),
        ("stop", {"stop"}, ["motor bus down"]),
    ],
)
def test_motors_that_will_not_stop_end_the_session(
    command: str,
    broken: set[str],
    causes: list[str],
    nats_ports: None,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO)
    jetbot = FaultyJetBot()

    async def scenario() -> None:
        async with running_cloud() as url, running_robot(url, jetbot=jetbot):
            async with operator(url) as user:
                await user.ask("connect", robot_id="r1")
                await user.command(command="forward")
                jetbot.broken = broken
                jetbot.calls.clear()
                assert user.channel is not None
                await user.channel.publish("command", {"command": command, "id": "1"})
                await user.channel.publish("command", {"command": "forward", "id": "2"})

                status = await user.next_status()
                assert (status["event"], status["id"]) == ("failed", "1")
                assert all(cause in status["reason"] for cause in causes)
                answer = await user.answer()
                assert answer["type"] == "disconnected"
                assert all(cause in answer["reason"] for cause in causes)
                assert "motors may still be running" in answer["reason"]
                assert jetbot.calls.count("forward") == (command == "forward")
                assert jetbot.left_motor.value == 1  # they really are
                assert "motors stopped" not in caplog.text

                # No new session either, until the motors are known to have stopped.
                answer = await user.ask("connect", robot_id="r1")
                assert answer["type"] == "disconnected"
                assert "motors may still be running" in answer["reason"]
                jetbot.broken = set()
                assert (await user.ask("connect", robot_id="r1"))["type"] == "active"
                assert (jetbot.left_motor.value, jetbot.right_motor.value) == (0, 0)
                assert (await user.command(command="forward"))["event"] == "executed"

    asyncio.run(scenario())


def test_motors_that_will_not_stop_at_the_end_are_reported(nats_ports: None) -> None:
    """And the servers are cleaned up regardless, or `nats_ports` would complain."""
    jetbot = FaultyJetBot()

    async def scenario() -> None:
        async with running_cloud() as url, running_robot(url, jetbot=jetbot):
            async with operator(url) as user:
                await user.ask("connect", robot_id="r1")
                await user.command(command="forward")
                jetbot.broken = {"stop"}
                reason = (await user.ask("disconnect"))["reason"]
                assert reason.startswith("user disconnected; robot failed, ")
                assert "motors may still be running, motor bus down" in reason

                jetbot.broken = set()
                assert (await user.ask("connect", robot_id="r1"))["type"] == "active"

    asyncio.run(scenario())


def test_a_failed_cleanup_does_not_hide_what_went_wrong_first(
    nats_ports: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    jetbot = FaultyJetBot()

    async def scenario() -> None:
        async with running_cloud() as url, running_robot(url, jetbot=jetbot):
            async with operator(url) as user:
                await user.ask("connect", robot_id="r1")
                jetbot.broken = {"stop"}
                signal_server("robot", signal.SIGKILL)
                reason = (await user.answer())["reason"]
                assert reason.startswith("robot failed, robot-")
                assert "exited unexpectedly" in reason
                assert "motors may still be running" in reason

    monkeypatch.setattr(mesh, "HEALTH_INTERVAL", 0.2)
    asyncio.run(scenario())


# Before the session is active


@dataclass
class Beginning:
    """A session that Robot has joined, before it is active."""

    player: Channel
    robot: ServerConnection
    statuses: asyncio.Queue[dict[str, Any]]  # what Robot says over the mesh
    reports: asyncio.Queue[dict[str, Any]]  # and to the cloud, except heartbeats

    async def status(self) -> dict[str, Any]:
        while True:
            status = await asyncio.wait_for(self.statuses.get(), 10)
            if status["event"] != "joined":
                return status

    async def report(self) -> dict[str, Any]:
        return await asyncio.wait_for(self.reports.get(), 10)


@asynccontextmanager
async def beginning(jetbot: FakeJetBot) -> AsyncGenerator[Beginning]:
    """The real robot, with a cloud that leaves the rest of the session to the test."""
    statuses: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
    reports: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
    connected: asyncio.Future[ServerConnection] = asyncio.Future()

    async def fake_cloud(ws: ServerConnection) -> None:
        await ws.recv()
        await ws.send(encode("registered"))
        seed = mesh.player_route()
        await ws.send(encode("start", session="s1", robot_id="r1", seed=seed))
        connected.set_result(ws)
        async for raw in ws:
            if (report := decode(raw))["type"] != "heartbeat":
                reports.put_nowait(report)

    async def note(channel: Channel, topic: str, data: bytes) -> None:
        if topic == "status":
            statuses.put_nowait(json.loads(data))

    async with (
        open_channel("player", "s1", "r1", note, ignore_failure) as player,
        serve(fake_cloud, "127.0.0.1", 0) as server,
    ):
        url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        task = asyncio.create_task(robot.run("r1", url, jetbot))
        try:
            yield Beginning(player, await connected, statuses, reports)
        finally:
            task.cancel()
            await asyncio.wait({task})


async def reach(start: Beginning, command: str) -> dict[str, Any]:
    """Repeat a command until Robot is linked closely enough to answer it."""
    async with asyncio.timeout(10):
        while start.statuses.empty():
            await start.player.publish("command", {"command": command})
            await asyncio.sleep(0.05)
    return await start.status()


def test_the_robot_does_not_move_before_its_session_is_active(
    nats_ports: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A command can reach Robot while it still waits for User to appear."""
    monkeypatch.setattr(mesh, "LINK_TIMEOUT", 1)
    jetbot = LoggingJetBot()

    async def scenario() -> None:
        async with beginning(jetbot) as start:
            status = await reach(start, "forward")
            assert (status["event"], status["command"]) == ("rejected", "forward")
            assert "not active" in status["reason"]
            await start.player.publish("command", {"command": "stop", "id": "1"})
            while status.get("id") != "1":
                status = await start.status()
            assert status["event"] == "executed"  # stopping is always allowed

            report = await start.report()
            assert report["type"] == "failed" and "can't see user-s1" in report["reason"]
            assert "forward" not in jetbot.calls and jetbot.calls[-1] == "stop"
            assert (jetbot.left_motor.value, jetbot.right_motor.value) == (0, 0)

    asyncio.run(scenario())


def test_early_commands_are_not_carried_out_late(nats_ports: None) -> None:
    """Robot refuses the ones still in its queue when the session becomes active."""
    jetbot = LoggingJetBot()

    async def ignore(channel: Channel, topic: str, data: bytes) -> None:
        pass

    async def scenario() -> None:
        async with (
            beginning(jetbot) as start,
            open_channel("user", "s1", "r1", ignore, ignore_failure, mesh.player_route()),
        ):
            assert (await start.report())["type"] == "ready"
            await start.player.wait_for_peers()
            # Through Robot's own server, so after the flush they have all reached it.
            address = f"nats://{mesh.HOST}:{mesh.PORTS['robot'].client}"
            early = await nats.connect(address, allow_reconnect=False)
            for number in range(QUEUED):
                command = json.dumps({"command": "forward", "id": number}).encode()
                await early.publish("robot/r1/command", command)
            await early.flush()
            await early.close()
            await start.robot.send(encode("active", robot_id="r1"))
            assert (await start.report())["type"] == "accepting"

            await start.player.publish("command", {"command": "forward", "id": "new"})
            events = {}
            while "new" not in events:
                status = await start.status()
                events[status["id"]] = status["event"]
            assert events.pop("new") == "executed"
            assert len(events) == QUEUED and set(events.values()) == {"rejected"}
            assert jetbot.calls.count("forward") == 1

    asyncio.run(scenario())


def test_an_early_stop_that_fails_is_reported_at_once(nats_ports: None) -> None:
    """Well before the 10 seconds that Robot would wait for User."""

    async def scenario() -> None:
        async with beginning(FaultyJetBot(broken={"stop"})) as start:
            assert (await reach(start, "stop"))["event"] == "failed"
            report = await asyncio.wait_for(start.report(), 5)
            assert report["type"] == "failed"
            assert "motors may still be running, motor bus down" in report["reason"]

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


def test_a_bug_in_the_user_program_ends_the_session(nats_ports: None) -> None:
    class Buggy(Operator):
        async def receive(self, channel: Channel, topic: str, data: bytes) -> None:
            if topic == "processed":
                raise ValueError("cannot draw this")

    async def scenario() -> None:
        async with running_cloud() as url, running_robot(url), connect(url) as ws:
            user = Buggy(ws)
            listening = asyncio.create_task(user.listen())
            assert (await user.ask("connect", robot_id="r1"))["type"] == "active"
            assert (await user.answer())["reason"] == "user failed, cannot draw this"
            listening.cancel()

    asyncio.run(scenario())


# Breaking things in the middle of a session


def signal_server(role: str, number: int) -> None:
    """Signal the role's newest server, found by the PID that starts its log lines."""
    lines = (mesh.LOG_DIR / f"{role}.log").read_text().splitlines()
    os.kill(int(lines[-1].split("]")[0].lstrip("[")), number)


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
    role: str, number: int, reason: str, nats_ports: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(mesh, "HEALTH_INTERVAL", 0.2)
    monkeypatch.setattr(mesh, "SHUTDOWN_TIMEOUT", 0.5)

    async def scenario() -> None:
        async with running_cloud() as url, running_robot(url) as jetbot:
            async with operator(url) as user:
                await user.ask("connect", robot_id="r1")
                await user.command(command="forward")
                signal_server(role, number)
                await wait_until_stopped(jetbot)
                answer = await user.answer()
                assert answer["type"] == "disconnected" and reason in answer["reason"]

                assert (await user.ask("connect", robot_id="r1"))["type"] == "active"
                assert (await user.command(command="stop"))["event"] == "executed"

    asyncio.run(scenario())


def test_a_failure_is_reported_before_a_frozen_server_is_cleaned_up(
    nats_ports: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only User notices that its server froze, and Robot drives on until it says so."""
    monkeypatch.setattr(mesh, "HEALTH_INTERVAL", 0.2)
    monkeypatch.setattr(mesh, "SHUTDOWN_TIMEOUT", 30)

    async def scenario() -> None:
        async with running_cloud() as url, running_robot(url) as jetbot:
            async with operator(url) as user:
                await user.ask("connect", robot_id="r1")
                await user.command(command="forward")
                signal_server("user", signal.SIGSTOP)
                await wait_until_stopped(jetbot, seconds=10)
                assert (await user.answer())["reason"].startswith("user failed, ")
                assert (await user.ask("connect", robot_id="r1"))["type"] == "active"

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
            task.cancel()
            await asyncio.wait({task})

    asyncio.run(scenario())
