"""The cloud, robots and users over real connections, in one process.

These cover what the pure decisions can't, which is timing, lost connections and
cleanup. The `nats_ports` fixture fails a test that leaves a NATS server behind.
"""

import asyncio
import json
import os
import signal
import socket
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from dataclasses import dataclass, field
from typing import Any

import pytest
from websockets.asyncio.client import ClientConnection, connect
from websockets.asyncio.server import ServerConnection, serve
from websockets.exceptions import ConnectionClosed

import cloud_service.main as cloud
import robot.main as robot
from cloud_service import session
from common import mesh
from common.channel import Channel, open_channel
from common.member import Member
from common.protocol import decode, encode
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
                assert "robot" in answer["reason"]
                assert await user.robots() == {"r1": "available"}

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


def test_motors_stop_if_the_session_fails_before_it_begins(
    nats_ports: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A command can reach Robot while it still waits for User to appear."""
    monkeypatch.setattr(mesh, "LINK_TIMEOUT", 1)
    jetbot = LoggingJetBot()

    async def scenario() -> None:
        failed: asyncio.Future[str] = asyncio.get_running_loop().create_future()

        async def cloud_without_a_user(ws: ServerConnection) -> None:
            await ws.recv()
            await ws.send(encode("registered"))
            seed = mesh.player_route()
            await ws.send(encode("start", session="s1", robot_id="r1", seed=seed))
            async for raw in ws:
                if decode(raw)["type"] == "failed":
                    failed.set_result(decode(raw)["reason"])

        async def ignore(channel: Channel, topic: str, data: bytes) -> None:
            pass

        async with (
            open_channel("player", "s1", "r1", ignore) as player,
            serve(cloud_without_a_user, "127.0.0.1", 0) as server,
        ):
            url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
            task = asyncio.create_task(robot.run("r1", url, jetbot))
            while not failed.done():
                await player.publish("command", {"command": "forward"})
                await asyncio.sleep(0.05)
            assert "can't see user-s1" in failed.result()
            assert "forward" in jetbot.calls and jetbot.calls[-1] == "stop"
            assert (jetbot.left_motor.value, jetbot.right_motor.value) == (0, 0)
            task.cancel()
            await asyncio.wait({task})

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
