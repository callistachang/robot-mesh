"""Own one nats-server child process, from launch to exit."""

import asyncio
import json
import os
import secrets
from asyncio.subprocess import Process
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, suppress

NATS_BIN = os.getenv("NATS_BIN", "nats-server")
HOST = "127.0.0.1"
STARTUP_TIMEOUT = 5.0  # seconds
SHUTDOWN_TIMEOUT = 5.0
POLL_INTERVAL = 0.05


class ServerError(RuntimeError):
    """Our nats-server did not become ready."""


def server_name(greeting: bytes) -> str | None:
    """Name in the `INFO {...}` line NATS sends on connect, None if it isn't one."""
    kind, _, body = greeting.partition(b" ")
    if kind != b"INFO":
        return None
    try:
        return json.loads(body).get("server_name")
    except ValueError:
        return None


@asynccontextmanager
async def nats_server(role: str, port: int) -> AsyncGenerator[Process]:
    """Run a nats-server for the duration of an `async with` block."""
    # A name unique to this launch lets us tell our child from any other server
    # that already holds the port.
    name = f"{role}-{secrets.token_hex(4)}"
    child = await asyncio.create_subprocess_exec(
        NATS_BIN, f"--name={name}", f"--addr={HOST}", f"--port={port}"
    )
    try:
        await _wait_until_ready(child, name, port)
        yield child
    finally:
        await _stop(child)


async def _wait_until_ready(child: Process, name: str, port: int) -> None:
    """Return once our own child answers on the port. A PID alone is not enough."""
    with suppress(TimeoutError):
        async with asyncio.timeout(STARTUP_TIMEOUT):
            while child.returncode is None:
                if server_name(await _read_greeting(port)) == name:
                    return
                await asyncio.sleep(POLL_INTERVAL)
    raise ServerError(
        f"{name} is not ready on {HOST}:{port} (exit code {child.returncode}). "
        "Check the server log above, the port may be in use."
    )


async def _read_greeting(port: int) -> bytes:
    """Return the first line sent by whoever holds the port, or b"" if none."""
    try:
        reader, writer = await asyncio.open_connection(HOST, port)
    except OSError:
        return b""
    try:
        return await reader.readline()
    except (OSError, ValueError):  # ValueError means the line was too long
        return b""
    finally:
        writer.close()


async def _stop(child: Process) -> None:
    """Ask the child to exit, force it if it stalls, and collect its status."""
    if child.returncode is None:
        with suppress(ProcessLookupError):  # it may exit just before the signal
            child.terminate()
    try:
        await asyncio.wait_for(child.wait(), SHUTDOWN_TIMEOUT)
    except TimeoutError:
        with suppress(ProcessLookupError):
            child.kill()
        await child.wait()
