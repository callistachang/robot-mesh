"""Owning and linking real nats-server processes.

The `nats_ports` fixture also fails a test that leaves any of its ports in use.
"""

import asyncio
import json
import os
import signal
import socket
from asyncio.subprocess import Process
from collections import defaultdict
from collections.abc import Awaitable, Callable
from dataclasses import astuple
from types import SimpleNamespace
from typing import Any, cast

import nats
import pytest

import cloud_service.player
from common import mesh
from common.channel import Channel, open_channel


def ignore_failure(error: Exception) -> None:
    """The log has the error, and whatever the test waits for won't arrive."""


async def assert_accepts_clients(role: str) -> None:
    port = mesh.PORTS[role].client
    client = await nats.connect(f"nats://{mesh.HOST}:{port}", allow_reconnect=False)
    await client.close()


# Ways a session can end while its server is running.
async def finish(child: Process) -> None:
    pass


async def fail(child: Process) -> None:
    raise LookupError("robot vanished")


async def cancel(child: Process) -> None:
    task = asyncio.current_task()
    assert task is not None  # always set inside a coroutine
    task.cancel()
    await asyncio.sleep(0)  # cancellation is delivered at the next await


async def freeze_server(child: Process) -> None:
    os.kill(child.pid, signal.SIGSTOP)  # it can no longer act on SIGTERM


@pytest.mark.parametrize(
    "ending, error, exit_code",
    [
        (finish, None, 0),
        (fail, LookupError, 0),
        (cancel, asyncio.CancelledError, 0),
        (freeze_server, None, -signal.SIGKILL),
    ],
)
def test_next_session_can_reuse_the_ports(
    ending: Callable[[Process], Awaitable[None]],
    error: type[BaseException] | None,
    exit_code: int,
    nats_ports: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(mesh, "SHUTDOWN_TIMEOUT", 1)  # only the frozen server waits
    children: list[Process] = []

    async def session() -> None:
        async with mesh.nats_server("robot", "one") as child:
            children.append(child)
            await assert_accepts_clients("robot")
            await ending(child)

    async def scenario() -> None:
        [outcome] = await asyncio.gather(session(), return_exceptions=True)
        assert isinstance(outcome, error or type(None))  # cleanup hides nothing

        [child] = children
        assert child.returncode == exit_code
        with pytest.raises(ProcessLookupError):
            os.kill(child.pid, 0)  # signal 0 asks the OS whether the PID exists

        async with mesh.nats_server("robot", "two"):
            await assert_accepts_clients("robot")

    asyncio.run(scenario())


def test_interrupted_cleanup_still_kills_a_frozen_server(nats_ports: None) -> None:
    async def scenario() -> None:
        frozen: asyncio.Future[Process] = asyncio.get_running_loop().create_future()

        async def session() -> None:
            async with mesh.nats_server("robot", "one") as child:
                await freeze_server(child)
                frozen.set_result(child)

        task = asyncio.create_task(session())
        child = await frozen
        await asyncio.sleep(0.2)  # now waiting for it to exit politely
        task.cancel()
        await asyncio.wait({task}, timeout=1)
        assert child.returncode == -signal.SIGKILL

    asyncio.run(scenario())


def test_never_adopts_another_nats_server(nats_ports: None) -> None:
    async def scenario() -> None:
        async with mesh.nats_server("robot", "one"):
            with pytest.raises(mesh.ServerError, match="robot-two .*exit code 1"):
                async with mesh.nats_server("robot", "two"):
                    pytest.fail("adopted a server it did not launch")
            await assert_accepts_clients("robot")  # and the owner is unharmed

    asyncio.run(scenario())


@pytest.mark.parametrize("taken", [0, 1, 2], ids=["client", "route", "monitor"])
def test_any_taken_port_is_a_startup_error(
    taken: int, nats_ports: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(mesh, "STARTUP_TIMEOUT", 1)

    async def scenario() -> None:
        with pytest.raises(mesh.ServerError) as failure:
            async with mesh.nats_server("robot", "one"):
                pytest.fail("started without all of its ports")
        log_file = mesh.LOG_DIR / "robot.log"
        assert str(log_file) in str(failure.value)  # and it says where to look
        assert "address already in use" in log_file.read_text()

    port = astuple(mesh.PORTS["robot"])[taken]
    with socket.create_server((mesh.HOST, port)):  # accepts, but never speaks
        asyncio.run(scenario())


# Three servers


class Recorder:
    """Keeps what one role receives, in order, by topic."""

    def __init__(self) -> None:
        self.received: dict[str, list[dict[str, Any]]] = defaultdict(list)

    async def receive(self, channel: Channel, topic: str, data: bytes) -> None:
        self.received[topic].append(json.loads(data))


async def eventually(condition: Callable[[], bool]) -> None:
    async with asyncio.timeout(5):
        while not condition():
            await asyncio.sleep(0.01)


def test_every_subscriber_gets_every_message_from_the_very_first(nats_ports: None) -> None:
    async def scenario() -> None:
        robot, player, user = Recorder(), Recorder(), Recorder()

        async def play(channel: Channel, topic: str, data: bytes) -> None:
            await player.receive(channel, topic, data)
            await cloud_service.player.receive(channel, topic, data)

        async with open_channel("player", "s1", "r1", play, ignore_failure) as from_player:
            seed = mesh.player_route()
            async with (
                open_channel("robot", "s1", "r1", robot.receive, ignore_failure, seed) as from_robot,
                open_channel("user", "s1", "r1", user.receive, ignore_failure, seed) as from_user,
            ):
                channels = from_player, from_robot, from_user
                await asyncio.gather(*(c.wait_for_peers() for c in channels))

                # No pause here. Being ready has to mean nothing gets lost.
                readings = [{"state": number} for number in range(200)]
                command = {"command": "stop", "state": 1}  # still not a reading
                for reading in readings:
                    await from_robot.publish("sensor", reading)
                await from_user.publish("command", command)
                for channel in channels:
                    await channel.announce("joined")

                roles = robot, player, user
                await eventually(lambda: len(user.received["processed"]) >= 200)
                await eventually(
                    lambda: all(len(r.received["status"]) >= 3 for r in roles)
                )
                await eventually(lambda: bool(robot.received["command"]))
                await asyncio.sleep(0.1)  # long enough for a duplicate to show up

                assert player.received["sensor"] == readings
                assert user.received["sensor"] == readings
                assert [r["state"] for r in user.received["processed"]] == [*range(200)]
                assert robot.received["command"] == [command]
                assert player.received["command"] == [command]
                for role in roles:
                    sources = sorted(s["source"] for s in role.received["status"])
                    assert sources == ["player", "robot", "user"]
                # and nobody hears what the brief doesn't send them
                assert set(robot.received) == {"command", "status"}
                assert set(player.received) == {"sensor", "command", "status"}
                assert set(user.received) == {"sensor", "processed", "status"}

    asyncio.run(scenario())


def test_a_closed_channel_ignores_messages(nats_ports: None) -> None:
    async def scenario() -> None:
        recorder = Recorder()
        async with open_channel("robot", "s1", "r1", recorder.receive, ignore_failure) as channel:
            await channel.publish("command", {"command": "stop"})
            await eventually(lambda: len(recorder.received["command"]) == 1)
            channel.open = False
            await channel.publish("command", {"command": "forward"})
            await asyncio.sleep(0.1)
            assert recorder.received["command"] == [{"command": "stop"}]

    asyncio.run(scenario())


def test_a_server_that_nobody_listens_on_does_not_count(
    nats_ports: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(mesh, "LINK_TIMEOUT", 1)

    async def scenario() -> None:
        ignore = Recorder().receive
        async with open_channel("player", "s1", "r1", ignore, ignore_failure):
            seed = mesh.player_route()
            async with (
                open_channel("robot", "s1", "r1", ignore, ignore_failure, seed) as robot,
                mesh.nats_server("user", "s1", seed),  # linked, but not subscribed
            ):
                with pytest.raises(mesh.ServerError) as failure:
                    await robot.wait_for_peers()
        assert "user-s1 on robot/r1/sensor" in str(failure.value)
        assert "player-s1" not in str(failure.value)

    asyncio.run(scenario())


def test_one_missed_check_is_forgiven_but_two_in_a_row_are_not(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    peers = [
        {
            "remote_name": f"{peer}-s1",
            "subscriptions_list": [f"robot/r1/{topic}" for topic in mesh.TOPICS[peer]],
        }
        for peer in ("player", "user")
    ]
    healthy: dict[str, Any] = {"routes": peers}
    silent: dict[str, Any] = {}
    reports = [silent, healthy, silent, healthy, silent, silent]
    monkeypatch.setattr(mesh, "HEALTH_INTERVAL", 0.01)
    monkeypatch.setattr(mesh, "ask_server", lambda port, path: reports.pop(0))

    alive = cast(Process, SimpleNamespace(returncode=None))
    with pytest.raises(mesh.ServerError, match="robot-s1 stopped answering"):
        asyncio.run(mesh.watch(alive, "robot", "s1", "r1"))
    assert reports == []
