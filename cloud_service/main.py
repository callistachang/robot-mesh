"""Connect robots and users, and run at most one session between them.

Assumption: Player starts when a user connects (section 4.3 of the brief), not when
the robot starts, as its overview suggests.
"""

import asyncio
import logging
import os
import signal
import sys
from contextlib import suppress
from dataclasses import dataclass, field
from typing import Any

from websockets.asyncio.server import ServerConnection, serve
from websockets.exceptions import ConnectionClosed, ConnectionClosedError

from cloud_service.core import robot_statuses, why_not_connect, why_not_register
from cloud_service.session import Session
from common.protocol import KEEPALIVE, ProtocolError, decode, encode

HOST = os.getenv("CLOUD_BIND", "127.0.0.1")
PORT = int(os.getenv("CLOUD_PORT", "8000"))
HEARTBEAT_TIMEOUT = float(os.getenv("HEARTBEAT_TIMEOUT", "6"))  # seconds

log = logging.getLogger("cloud")


@dataclass
class Cloud:
    robots: dict[str, ServerConnection] = field(default_factory=dict)
    session: Session | None = None
    session_task: asyncio.Task[None] | None = None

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
                        if session := self._session_of("user", ws):
                            session.record("user", message)
                    case kind:
                        error = f"unknown message type {kind!r}"
                        await ws.send(encode("error", message=error))
        except ConnectionClosedError:
            pass  # the client vanished, the cleanup below is the same
        finally:
            if session := self._session_of("user", ws):
                session.lost("user")

    def _busy_robot(self) -> str | None:
        return self.session.robot_id if self.session else None

    def _session_of(self, role: str, ws: ServerConnection) -> Session | None:
        """The session, if this very connection has this role in it."""
        if self.session and self.session.members[role] is ws:
            return self.session
        return None

    async def _connect(self, user: ServerConnection, robot_id: Any) -> None:
        problem = why_not_connect(robot_id, self.robots, self._busy_robot())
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
        if session := self._session_of("user", user):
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
            reason = session.end_reason or reason  # a failed cleanup hides nothing
        finally:
            self.session = None  # before telling the user, who may retry at once
            log.info("session %s over, %s", session.id, reason)
        with suppress(ConnectionClosed):
            await session.members["user"].send(encode("disconnected", reason=reason))

    async def _serve_robot(self, ws: ServerConnection, robot_id: Any) -> None:
        """Keep a robot listed for as long as its heartbeats arrive."""
        problem = why_not_register(robot_id, self.robots)
        if problem:
            log.warning("refused a robot, %s", problem)
            await ws.send(encode("error", message=problem))
            return
        # No await since the check, so no other robot can have taken the ID.
        self.robots[robot_id] = ws
        log.info("%s registered", robot_id)
        reason = "disconnected"
        try:
            await ws.send(encode("registered"))
            await self._read_until_silent(ws)
        except ConnectionClosedError:
            reason = "connection lost"
        except TimeoutError:
            reason = "heartbeat expired"
        finally:
            del self.robots[robot_id]
            log.info("%s removed, %s", robot_id, reason)
            if session := self._session_of("robot", ws):
                session.lost("robot")
        await ws.close(reason=reason)  # last, a frozen robot is slow to close

    async def _read_until_silent(self, ws: ServerConnection) -> None:
        """Read from a robot. TimeoutError if it stays connected but stops beating."""
        clock = asyncio.get_running_loop().time  # monotonic, unlike the time of day
        async with asyncio.timeout(HEARTBEAT_TIMEOUT) as deadline:
            async for raw in ws:
                try:
                    message = decode(raw)
                except ProtocolError as error:
                    log.warning("ignored a bad message from a robot, %s", error)
                    continue
                if message["type"] == "heartbeat":
                    deadline.reschedule(clock() + HEARTBEAT_TIMEOUT)
                elif session := self._session_of("robot", ws):
                    session.record("robot", message)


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


def main() -> None:
    # `kill` and a closed terminal should clean up just like Ctrl+C. A program that a
    # script starts with `&` ignores Ctrl+C, so turn that back on first.
    signal.signal(signal.SIGINT, signal.default_int_handler)
    signal.signal(signal.SIGTERM, lambda *_: signal.raise_signal(signal.SIGINT))
    signal.signal(signal.SIGHUP, lambda *_: signal.raise_signal(signal.SIGINT))
    logging.basicConfig(level=logging.INFO, format="[%(name)s] %(message)s")
    logging.getLogger("websockets").setLevel(logging.WARNING)
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        pass
    except OSError as error:
        sys.exit(f"[cloud] cannot listen on {HOST}:{PORT}: {error}")


if __name__ == "__main__":
    main()
