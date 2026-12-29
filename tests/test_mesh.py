"""Owning and linking real nats-server processes.

The `nats_ports` fixture also fails a test that leaves any of its ports in use.
"""

import asyncio
import json
import socket
from collections import defaultdict
from collections.abc import Callable
from dataclasses import astuple
from typing import Any

import nats
import pytest

import cloud_service.player
from common import mesh
from common.channel import Channel, open_channel


async def assert_accepts_clients(role: str) -> None:
    port = mesh.PORTS[role].client
    client = await nats.connect(f"nats://{mesh.HOST}:{port}", allow_reconnect=False)
    await client.close()


def test_failed_session_releases_its_ports(nats_ports: None) -> None:
    async def scenario() -> None:
        with pytest.raises(RuntimeError, match="robot vanished"):
            async with mesh.nats_server("robot", "one"):
                await assert_accepts_clients("robot")
                raise RuntimeError("robot vanished")

        async with mesh.nats_server("robot", "two"):
            await assert_accepts_clients("robot")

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


def test_every_subscriber_gets_every_message_from_the_very_first(
    nats_ports: None,
) -> None:
    async def scenario() -> None:
        robot, player, user = Recorder(), Recorder(), Recorder()

        async def play(channel: Channel, topic: str, data: bytes) -> None:
            await player.receive(channel, topic, data)
            await cloud_service.player.receive(channel, topic, data)

        readings = [{"state": number} for number in range(200)]
        command = {"command": "stop", "state": 1}  # still not a reading

        async with (
            open_channel("player", "s1", "r1", play) as from_player,
            open_channel(
                "robot", "s1", "r1", robot.receive, mesh.player_address()
            ) as from_robot,
        ):

            async def publish_readings() -> None:
                await from_robot.wait_for_peers()
                for reading in readings:
                    await from_robot.publish("sensor", reading)

            # Robot starts before User's server exists, so not waiting loses readings.
            publishing = asyncio.create_task(publish_readings())
            async with open_channel(
                "user", "s1", "r1", user.receive, mesh.player_address()
            ) as from_user:
                await publishing
                await asyncio.gather(
                    from_player.wait_for_peers(), from_user.wait_for_peers()
                )
                await from_user.publish("command", command)
                for channel in from_player, from_robot, from_user:
                    await channel.publish_status("joined")

                roles = robot, player, user
                await eventually(lambda: len(user.received["processed"]) >= 200)
                await eventually(
                    lambda: all(len(r.received["status"]) >= 3 for r in roles)
                )
                await eventually(lambda: bool(robot.received["command"]))
                await asyncio.sleep(0.1)  # long enough for a duplicate to show up

                assert player.received["sensor"] == readings
                assert user.received["sensor"] == readings
                assert user.received["processed"] == [
                    {"state": n, "status": "normal" if n < 30 else "high"}
                    for n in range(200)
                ]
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


def test_a_server_that_nobody_listens_on_does_not_count(
    nats_ports: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(mesh, "LINK_TIMEOUT", 1)

    async def scenario() -> None:
        ignore = Recorder().receive
        async with open_channel("player", "s1", "r1", ignore):
            seed = mesh.player_address()
            async with (
                open_channel("robot", "s1", "r1", ignore, seed) as robot,
                mesh.nats_server("user", "s1", seed),  # linked, but not subscribed
            ):
                with pytest.raises(mesh.ServerError) as failure:
                    await robot.wait_for_peers()
        assert "user-s1 on robot/r1/sensor" in str(failure.value)
        assert "player-s1" not in str(failure.value)

    asyncio.run(scenario())
