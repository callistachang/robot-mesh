"""Run one nats-server child process and link it to the other two."""

import asyncio
import http.client
import os
from asyncio.subprocess import Process
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, suppress
from pathlib import Path

from common.topics import missing
from common.topology import Ports, name_for, ports_for, server_name

NATS_BIN = os.getenv("NATS_BIN", "nats-server")
HOST = "127.0.0.1"  # clients and monitoring never leave this machine
ROUTE_BIND = os.getenv("ROUTE_BIND", HOST)
PLAYER_HOST = os.getenv("PLAYER_HOST", HOST)  # where the other two find Player
PORT_OFFSET = int(os.getenv("PORT_OFFSET", "0"))
LOG_DIR = Path(os.getenv("NATS_LOG_DIR", "logs"))
STARTUP_TIMEOUT = 5.0  # seconds
LINK_TIMEOUT = 10.0
SHUTDOWN_TIMEOUT = 5.0
POLL_INTERVAL = 0.05


class ServerError(RuntimeError):
    """Our nats-server did not start or did not reach its peers."""


def player_route() -> str:
    """The one address Robot and User are given. NATS shares the rest."""
    return f"nats://{PLAYER_HOST}:{ports_for('player', PORT_OFFSET).route}"


def client_url(role: str) -> str:
    return f"nats://{HOST}:{ports_for(role, PORT_OFFSET).client}"


@asynccontextmanager
async def nats_server(
    role: str, session: str, seed: str | None = None
) -> AsyncGenerator[Process]:
    """Run this role's nats-server for the duration of an `async with` block."""
    name, ports = name_for(role, session), ports_for(role, PORT_OFFSET)
    args = [
        f"--name={name}",
        f"--cluster_name={session}",
        f"--addr={HOST}",
        f"--port={ports.client}",
        f"--http_port={ports.monitor}",
        f"--cluster=nats://{ROUTE_BIND}:{ports.route}",
        "--no_advertise",
    ]
    if seed:
        args.append(f"--routes={seed}")
    log_file = LOG_DIR / f"{role}.log"
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    with log_file.open("ab") as log:  # the child keeps its own copy of this handle
        child = await asyncio.create_subprocess_exec(NATS_BIN, *args, stderr=log)
    try:
        await _wait_until_ready(child, name, ports, log_file)
        yield child
    finally:
        await _stop(child)


async def wait_for_peers(role: str, session: str, robot_id: str) -> None:
    """Return once this role's server knows everyone who receives its messages."""
    port = ports_for(role, PORT_OFFSET).monitor
    absent: list[str] = []
    with suppress(TimeoutError):
        async with asyncio.timeout(LINK_TIMEOUT):
            while True:
                routez = await asyncio.to_thread(read_routez, port)
                absent = missing(role, session, robot_id, routez)
                if not absent:
                    return
                await asyncio.sleep(POLL_INTERVAL)
    raise ServerError(f"{name_for(role, session)} can't see {', '.join(absent)}")


def read_routez(port: int) -> bytes:
    """Ask our own server for its links and what each peer wants. b"" on failure."""
    connection = http.client.HTTPConnection(HOST, port, timeout=1)
    try:
        connection.request("GET", "/routez?subs=1")
        return connection.getresponse().read()
    except (OSError, http.client.HTTPException):
        return b""
    finally:
        connection.close()


async def _wait_until_ready(
    child: Process, name: str, ports: Ports, log_file: Path
) -> None:
    """Return once our own child answers both clients and other servers."""
    waiting = [ports.client, ports.route]
    with suppress(TimeoutError):
        async with asyncio.timeout(STARTUP_TIMEOUT):
            while child.returncode is None:
                if server_name(await _read_greeting(waiting[0])) == name:
                    waiting.pop(0)
                    if not waiting:
                        return
                else:
                    await asyncio.sleep(POLL_INTERVAL)
    raise ServerError(
        f"{name} is not ready on {HOST}:{waiting[0]} (exit code {child.returncode}). "
        f"See {log_file}, one of its ports may be in use."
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
