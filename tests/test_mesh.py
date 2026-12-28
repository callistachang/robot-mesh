"""Decisions are tested with plain values, process ownership with the real server."""

import asyncio
import os
import signal
import socket
from asyncio.subprocess import Process
from collections.abc import Awaitable, Callable

import nats
import pytest

from common import mesh


@pytest.mark.parametrize(
    "greeting, name",
    [
        (b'INFO {"server_id":"NA","server_name":"robot-1f"} \r\n', "robot-1f"),
        (b"", None),  # nobody listening, or closed without a word
        (b"+OK 42\r\n", None),  # another protocol, even if the rest is valid JSON
        (b'INFO {"server_id":"NA","server_na', None),  # died mid-line
    ],
)
def test_only_a_complete_nats_greeting_identifies_a_server(
    greeting: bytes, name: str | None
) -> None:
    assert mesh.server_name(greeting) == name


@pytest.fixture
def port() -> int:
    """Let the OS pick a free port so tests never touch a running demo or lab."""
    with socket.socket() as s:
        s.bind((mesh.HOST, 0))
        return s.getsockname()[1]


async def assert_accepts_clients(port: int) -> None:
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
def test_next_session_can_reuse_the_port(
    ending: Callable[[Process], Awaitable[None]],
    error: type[BaseException] | None,
    exit_code: int,
    port: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(mesh, "SHUTDOWN_TIMEOUT", 1)  # only the frozen server waits
    children: list[Process] = []

    async def session() -> None:
        async with mesh.nats_server("test", port) as child:
            children.append(child)
            await assert_accepts_clients(port)
            await ending(child)

    async def scenario() -> None:
        [outcome] = await asyncio.gather(session(), return_exceptions=True)
        assert isinstance(outcome, error or type(None))  # cleanup hides nothing

        [child] = children
        assert child.returncode == exit_code
        with pytest.raises(ProcessLookupError):
            os.kill(child.pid, 0)  # signal 0 asks the OS whether the PID exists

        async with mesh.nats_server("test", port):
            await assert_accepts_clients(port)

    asyncio.run(scenario())


def test_never_adopts_another_nats_server(port: int) -> None:
    async def scenario() -> None:
        async with mesh.nats_server("test", port):
            with pytest.raises(mesh.ServerError, match=f"{port} .exit code 1"):
                async with mesh.nats_server("test", port):
                    pytest.fail("adopted a server it did not launch")
            await assert_accepts_clients(port)  # and the owner is unharmed

    asyncio.run(scenario())


def test_gives_up_on_a_port_owner_that_never_speaks(
    port: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(mesh, "STARTUP_TIMEOUT", 1)

    async def scenario() -> None:
        with pytest.raises(mesh.ServerError, match=str(port)):
            async with mesh.nats_server("test", port):
                pytest.fail("mistook a silent listener for NATS")

    with socket.create_server((mesh.HOST, port)):
        asyncio.run(scenario())
