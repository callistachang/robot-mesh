"""Owning and linking real nats-server processes.

The `offset` fixture also fails a test that leaves any of its ports in use.
"""

import asyncio
import os
import signal
import socket
from asyncio.subprocess import Process
from collections.abc import Awaitable, Callable
from dataclasses import astuple

import nats
import pytest

from common import mesh
from common.topology import ports_for


async def assert_accepts_clients(role: str) -> None:
    port = ports_for(role, mesh.PORT_OFFSET).client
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
    offset: int,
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


def test_never_adopts_another_nats_server(offset: int) -> None:
    async def scenario() -> None:
        async with mesh.nats_server("robot", "one"):
            with pytest.raises(mesh.ServerError, match="robot-two .*exit code 1"):
                async with mesh.nats_server("robot", "two"):
                    pytest.fail("adopted a server it did not launch")
            await assert_accepts_clients("robot")  # and the owner is unharmed

    asyncio.run(scenario())


@pytest.mark.parametrize("taken", [0, 1, 2], ids=["client", "route", "monitor"])
def test_any_taken_port_is_a_startup_error(
    taken: int, offset: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(mesh, "STARTUP_TIMEOUT", 1)

    async def scenario() -> None:
        with pytest.raises(mesh.ServerError) as failure:
            async with mesh.nats_server("robot", "one"):
                pytest.fail("started without all of its ports")
        log_file = mesh.LOG_DIR / "robot.log"
        assert str(log_file) in str(failure.value)  # and it says where to look
        assert "address already in use" in log_file.read_text()

    port = astuple(ports_for("robot", offset))[taken]
    with socket.create_server((mesh.HOST, port)):  # accepts, but never speaks
        asyncio.run(scenario())


def test_robot_and_user_find_each_other_through_player(offset: int) -> None:
    async def scenario() -> None:
        seed = mesh.player_route()
        async with (
            mesh.nats_server("player", "s1"),
            mesh.nats_server("robot", "s1", seed),
            mesh.nats_server("user", "s1", seed),
        ):
            for role in "player", "robot", "user":
                await mesh.wait_for_peers(role, "s1")

    asyncio.run(scenario())


def test_an_incomplete_triangle_names_who_is_missing(
    offset: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(mesh, "LINK_TIMEOUT", 1)

    async def scenario() -> None:
        async with (
            mesh.nats_server("player", "s1"),
            mesh.nats_server("robot", "s1", mesh.player_route()),
        ):
            with pytest.raises(mesh.ServerError, match="no link to user-s1$"):
                await mesh.wait_for_peers("robot", "s1")

    asyncio.run(scenario())
