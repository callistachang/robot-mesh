"""Run one nats-server and check that it can see the other two."""

import asyncio
import http.client
import json
import os
import time
from asyncio.subprocess import Process
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any

NATS_BIN = "nats-server"
HOST = "127.0.0.1"  # clients and monitoring never leave this machine
# There is no password or encryption, so by default only this machine can connect.
ROUTE_BIND = os.getenv("ROUTE_BIND", HOST)
PLAYER_HOST = os.getenv("PLAYER_HOST", HOST)  # where the other two find Player
LOG_DIR = Path(os.getenv("NATS_LOG_DIR", "logs"))
STARTUP_TIMEOUT = 5.0  # seconds
LINK_TIMEOUT = 10.0
SHUTDOWN_TIMEOUT = 2.0
POLL_INTERVAL = 0.05
HEALTH_INTERVAL = 1.0


@dataclass(frozen=True)
class Ports:
    client: int
    route: int
    monitor: int


# The first session's ports. All servers may share one machine, so every port differs.
BASE_PORTS = {
    "player": Ports(14222, 16222, 18222),
    "robot": Ports(14223, 16223, 18223),
    "user": Ports(14224, 16224, 18224),
}
PORT_STEP = 10  # how far apart the ports of two sessions are

# Assumption: Player also receives commands, so it sees exactly what Robot sees. Only
# Robot acts on them.
TOPICS = {
    "player": ["sensor", "command", "status"],
    "robot": ["command", "status"],
    "user": ["sensor", "processed", "status"],
}


class ServerError(RuntimeError):
    """Our nats-server did not start, died, or can't see the other two."""


def ports_for(role: str, slot: int) -> Ports:
    """This role's ports. Sessions that run at the same time have different slots."""
    base = BASE_PORTS[role]
    shift = slot * PORT_STEP
    return Ports(base.client + shift, base.route + shift, base.monitor + shift)


def log_path(role: str, robot_id: str) -> Path:
    return LOG_DIR / f"{role}-{robot_id}.log"


def player_address(slot: int) -> str:
    """The one address Robot and User are given.

    Both connect to Player, and NATS then tells them each other's address.
    """
    return f"nats://{PLAYER_HOST}:{ports_for('player', slot).route}"


@asynccontextmanager
async def nats_server(
    role: str,
    session: str,
    robot_id: str,
    ports: Ports,
    player_address: str | None = None,
) -> AsyncGenerator[Process]:
    """Run this role's nats-server for the duration of an `async with` block."""
    args = [
        f"--name={role}-{session}",
        f"--cluster_name={session}",
        f"--addr={HOST}",
        f"--port={ports.client}",
        f"--http_port={ports.monitor}",
        f"--cluster=nats://{ROUTE_BIND}:{ports.route}",
        "--no_advertise",
    ]
    if player_address:
        args.append(f"--routes={player_address}")

    LOG_DIR.mkdir(parents=True, exist_ok=True)
    log_file = log_path(role, robot_id)
    with open(log_file, "ab") as log:
        # In its own process group, or Ctrl+C in the terminal would hit the server
        # directly and it would vanish before we are done with it.
        server = await asyncio.create_subprocess_exec(
            NATS_BIN, *args, stderr=log, process_group=0
        )
    try:
        await _wait_until_ready(server, f"{role}-{session}", ports.monitor, log_file)
        yield server
    finally:
        await _stop(server)


async def _wait_until_ready(
    server: Process, name: str, port: int, log_file: Path
) -> None:
    """Wait until our own server says it is healthy."""
    advice = f"See {log_file}, one of its ports may be in use"
    deadline = time.monotonic() + STARTUP_TIMEOUT
    while time.monotonic() < deadline:
        if server.returncode is not None:
            code = server.returncode
            raise ServerError(f"{name} quit with exit code {code}. {advice}")
        # Someone else's server may hold the port, so check the name first.
        routez = await asyncio.to_thread(read_monitor, port, "/routez")
        if routez.get("server_name") == name:
            health = await asyncio.to_thread(read_monitor, port, "/healthz")
            if health.get("status") == "ok":
                return
        await asyncio.sleep(POLL_INTERVAL)
    raise ServerError(f"{name} took too long to start. {advice}")


async def _stop(server: Process) -> None:
    """Ask the server to exit, and kill it if it doesn't."""
    if server.returncode is None:
        with suppress(ProcessLookupError):  # it may exit just before the signal
            server.terminate()
    try:
        with suppress(TimeoutError):
            await asyncio.wait_for(server.wait(), SHUTDOWN_TIMEOUT)
    finally:  # also when we are cancelled while waiting
        if server.returncode is None:
            with suppress(ProcessLookupError):
                server.kill()
            await server.wait()


async def wait_for_peers(role: str, session: str, robot_id: str, port: int) -> None:
    """Wait until our server knows what the other two subscribe to.

    NATS silently drops a message that nobody is known to want, so publishing
    any earlier could lose it.
    """
    absent = []
    deadline = time.monotonic() + LINK_TIMEOUT
    while time.monotonic() < deadline:
        routez = await asyncio.to_thread(read_monitor, port, "/routez?subs=1")
        absent = find_missing_peers(role, session, robot_id, routez)
        if not absent:
            return
        await asyncio.sleep(POLL_INTERVAL)
    raise ServerError(f"{role}-{session} can't see {', '.join(absent)}")


async def watch_links(
    server: Process, role: str, session: str, robot_id: str, port: int
) -> None:
    """Check our server every second, and raise once something is wrong.

    A frozen server stays alive but stops answering. One bad check is forgiven.
    """
    name = f"{role}-{session}"
    failures = 0
    while True:
        await asyncio.sleep(HEALTH_INTERVAL)
        if server.returncode is not None:
            raise ServerError(
                f"{name} exited unexpectedly with code {server.returncode}. "
                f"See {log_path(role, robot_id)}"
            )
        routez = await asyncio.to_thread(read_monitor, port, "/routez?subs=1")
        absent = find_missing_peers(role, session, robot_id, routez)
        failures = failures + 1 if absent else 0
        if failures == 2:
            if not routez:
                raise ServerError(f"{name} stopped answering")
            raise ServerError(f"{name} lost sight of {', '.join(absent)}")


def read_monitor(port: int, path: str) -> dict[str, Any]:
    """Get a page from a server's monitor. {} if it doesn't answer properly."""
    connection = http.client.HTTPConnection(HOST, port, timeout=1)
    try:
        connection.request("GET", path)
        return json.loads(connection.getresponse().read())
    except (OSError, http.client.HTTPException, ValueError):
        return {}
    finally:
        connection.close()


def peer_subscriptions(routez: dict[str, Any]) -> dict[str, set[str]]:
    """The subjects each linked server wants. NATS opens several sockets per peer."""
    peers: dict[str, set[str]] = {}
    for route in routez.get("routes") or []:
        subjects = peers.setdefault(route.get("remote_name", ""), set())
        subjects.update(route.get("subscriptions_list") or [])
    return peers


def find_missing_peers(
    role: str, session: str, robot_id: str, routez: dict[str, Any]
) -> list[str]:
    """The peers and subscriptions our server hasn't heard about yet."""
    seen = peer_subscriptions(routez)
    absent = []
    for peer, topics in TOPICS.items():
        name = f"{peer}-{session}"
        if peer == role:
            continue
        if name not in seen:
            absent.append(name)
            continue
        for topic in topics:
            subject = f"robot/{robot_id}/{topic}"
            if subject not in seen[name]:
                absent.append(f"{name} on {subject}")
    return absent
