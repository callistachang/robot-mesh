"""Connect robots and users, and run at most one session between them.

Assumption: Player starts when a user connects. Section 1 says it starts with the
robot, but section 4.3 says it starts with the user. We follow 4.3, because until a user
connects there is nobody to send the results to.
"""

import asyncio
import logging
import os
import sys
import time
from contextlib import suppress
from typing import Any

from websockets.asyncio.server import ServerConnection, serve
from websockets.exceptions import ConnectionClosed

from cloud_service.core import (
    find_connection_problem,
    find_registration_problem,
    robot_statuses,
)
from cloud_service.session import Session
from common.protocol import ProtocolError, decode, encode
from common.runtime import KEEPALIVE, install_signal_handlers

HOST = os.getenv("CLOUD_BIND", "127.0.0.1")
PORT = int(os.getenv("CLOUD_PORT", "8000"))
# Assumption: the brief gives no timing. Robots send a heartbeat every 2 seconds and are
# removed after 6 seconds of silence, so a late one does no harm.
HEARTBEAT_TIMEOUT = float(os.getenv("HEARTBEAT_TIMEOUT", "6"))  # seconds

log = logging.getLogger("cloud")


class Cloud:
    def __init__(self) -> None:
        self.robots: dict[str, ServerConnection] = {}
        # Assumption: one session at a time, across all robots. The brief wants a Player
        # for each robot, but doesn't say what a second user gets. One session shows the
        # whole flow, and a second user is told to try later. To support more, give each
        # robot its own Session and its own set of ports.
        self.session: Session | None = None
        self.session_task: asyncio.Task[None] | None = None

    async def handle(self, ws: ServerConnection) -> None:
        """Serve one connection. A robot registers, any other client is a user."""
        try:
            async for raw in ws:
                try:
                    message = decode(raw)
                except ProtocolError as error:
                    await ws.send(encode("error", message=str(error)))
                    continue
                match message["type"]:
                    case "register":
                        await self._serve_robot(ws, message.get("robot_id"))
                        return
                    case "list":
                        robots = robot_statuses(self.robots, self._busy_robot())
                        await ws.send(encode("robots", robots=robots))
                    case "connect":
                        await self._connect(ws, message.get("robot_id"))
                    case "disconnect":
                        await self._disconnect(ws)
                    case "ready" | "failed" | "stopped":
                        session = self._session_of("user", ws)
                        if session:
                            session.handle_report("user", message)
                    case kind:
                        error = f"unknown message type {kind!r}"
                        await ws.send(encode("error", message=error))
        except ConnectionClosed:
            pass  # the client left, and the cleanup below is always the same
        finally:
            session = self._session_of("user", ws)
            if session:
                session.handle_lost_connection("user")

    def _busy_robot(self) -> str | None:
        return self.session.robot_id if self.session else None

    def _session_of(self, role: str, ws: ServerConnection) -> Session | None:
        """The current session, if this connection is its robot or its user."""
        if self.session and self.session.members[role] is ws:
            return self.session
        return None

    async def _connect(self, user: ServerConnection, robot_id: Any) -> None:
        problem = find_connection_problem(robot_id, self.robots, self._busy_robot())
        if problem:
            await user.send(encode("error", message=problem))
            return
        # No await since the check, so no other user can have taken the session.
        members = {"robot": self.robots[robot_id], "user": user}
        self.session = Session(robot_id, members)
        log.info("session %s starting with %s", self.session.id, robot_id)
        # A task of its own, because this connection must go on reading.
        self.session_task = asyncio.create_task(self._run_session(self.session))

    async def _disconnect(self, user: ServerConnection) -> None:
        session = self._session_of("user", user)
        if session:
            session.end("user disconnected")
        else:
            await user.send(encode("error", message="you are not connected"))

    async def _run_session(self, session: Session) -> None:
        reason = "internal error in the cloud"
        try:
            reason = await session.run()
        except asyncio.CancelledError:
            reason = "cloud shutting down"
            raise
        except Exception:
            log.exception("session %s crashed", session.id)
        finally:
            self.session = None  # before telling the user, who may retry at once
            log.info("session %s over, %s", session.id, reason)
        with suppress(ConnectionClosed):
            await session.members["user"].send(encode("disconnected", reason=reason))

    async def _serve_robot(self, ws: ServerConnection, robot_id: Any) -> None:
        """Keep a robot listed for as long as its heartbeats arrive."""
        problem = find_registration_problem(robot_id, self.robots)
        if problem:
            log.warning("refused a robot, %s", problem)
            await ws.send(encode("error", message=problem))
            return
        # No await since the check, so no other robot can have taken the ID.
        self.robots[robot_id] = ws
        log.info("%s registered", robot_id)
        reason = "cloud shutting down"
        try:
            await ws.send(encode("registered"))
            await self._read_robot_messages(ws)
        except ConnectionClosed:
            reason = "connection closed"
        except TimeoutError:
            reason = "heartbeat expired"
        finally:
            del self.robots[robot_id]
            log.info("%s removed, %s", robot_id, reason)
            session = self._session_of("robot", ws)
            if session:
                session.handle_lost_connection("robot")
        await ws.close(reason=reason)  # last, a frozen robot is slow to close

    async def _read_robot_messages(self, ws: ServerConnection) -> None:
        """Runs until the robot leaves. TimeoutError if its heartbeats stop."""
        last_heartbeat = time.monotonic()
        while True:
            time_left = last_heartbeat + HEARTBEAT_TIMEOUT - time.monotonic()
            raw = await asyncio.wait_for(ws.recv(), time_left)
            try:
                message = decode(raw)
            except ProtocolError as error:
                log.warning("ignored a bad message from a robot, %s", error)
                continue
            if message["type"] == "heartbeat":
                last_heartbeat = time.monotonic()
                continue
            session = self._session_of("robot", ws)
            if session:
                session.handle_report("robot", message)


async def run() -> None:
    async with serve(
        Cloud().handle,
        HOST,
        PORT,
        ping_interval=KEEPALIVE,
        ping_timeout=KEEPALIVE,
        close_timeout=KEEPALIVE,
    ) as server:
        log.info("listening on ws://%s:%d", HOST, PORT)
        await server.serve_forever()


if __name__ == "__main__":
    install_signal_handlers()
    logging.basicConfig(level=logging.INFO, format="[%(name)s] %(message)s")
    logging.getLogger("websockets").setLevel(logging.WARNING)
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        pass
    except OSError as error:
        sys.exit(f"[cloud] cannot listen on {HOST}:{PORT}: {error}")
