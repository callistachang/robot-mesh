"""Connect robots and users, and run at most one session between them."""

import asyncio
import logging
import os
import sys
from contextlib import suppress

from websockets.asyncio.server import ServerConnection, serve
from websockets.exceptions import ConnectionClosed, ConnectionClosedError

from cloud_service.core import (
    Admit,
    Close,
    Failed,
    Heartbeat,
    Ignore,
    Open,
    Ready,
    Refuse,
    Reply,
    Stopped,
    View,
    decide,
    decide_robot,
)
from cloud_service.session import Session
from common.protocol import KEEPALIVE, encode
from common.tasks import exit_cleanly_when_told_to

HOST = os.getenv("CLOUD_BIND", "127.0.0.1")
PORT = int(os.getenv("CLOUD_PORT", "8000"))
HEARTBEAT_TIMEOUT = float(os.getenv("HEARTBEAT_TIMEOUT", "6"))  # seconds

log = logging.getLogger("cloud")


class Cloud:
    def __init__(self) -> None:
        self.robots: dict[str, ServerConnection] = {}
        self.session: Session | None = None
        self._session_task: asyncio.Task[None] | None = None

    async def handle(self, ws: ServerConnection) -> None:
        """Serve one connection. A robot registers, any other client is a user."""
        try:
            async for raw in ws:
                # Nothing may yield to the event loop between deciding and acting,
                # or two clients could claim the same robot ID or session.
                match decide(raw, self._view(ws)):
                    case Reply(message):
                        await ws.send(message)
                    case Refuse(reason):
                        log.warning("refused a robot, %s", reason)
                        await ws.send(encode("error", message=reason))
                        return
                    case Admit(robot_id):
                        await self._keep_registered(ws, robot_id)
                        return
                    case Open(robot_id):
                        self._open_session(robot_id, ws)
                    case Close():
                        if self.session:
                            self.session.end("user disconnected")
                    case (Ready() | Failed() | Stopped()) as progress:
                        if self.session:
                            self.session.record("user", progress)
                    case Ignore():
                        pass
        except ConnectionClosedError:
            pass  # the client vanished, the cleanup below is the same
        finally:
            if self.session and self.session.members["user"] is ws:
                self.session.lost("user")

    def _view(self, ws: ServerConnection) -> View:
        session = self.session
        mine = session is not None and ws in session.members.values()
        return View(
            robots=self.robots.keys(),
            busy_robot=session.robot_id if session else None,
            own_session=session.id if session and mine else None,
        )

    def _open_session(self, robot_id: str, user: ServerConnection) -> None:
        self.session = Session(robot_id, self.robots[robot_id], user)
        log.info("session %s starting with %s", self.session.id, robot_id)
        # A task of its own, because this connection must go on reading.
        self._session_task = asyncio.create_task(self._run_session(self.session, user))

    async def _run_session(self, session: Session, user: ServerConnection) -> None:
        reason = "internal error in the cloud"
        try:
            reason = await session.run()
        except Exception:
            log.exception("session %s crashed", session.id)
        finally:
            self.session = None  # before telling the user, who may retry at once
            log.info("session %s over, %s", session.id, reason)
        with suppress(ConnectionClosed):
            await user.send(encode("disconnected", reason=reason))

    async def _keep_registered(self, ws: ServerConnection, robot_id: str) -> None:
        """Keep a robot listed for as long as its heartbeats arrive."""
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
            if self.session and self.session.members["robot"] is ws:
                self.session.lost("robot")
        await ws.close(reason=reason)  # last, a frozen robot is slow to close

    async def _read_until_silent(self, ws: ServerConnection) -> None:
        """Read from a robot. TimeoutError if it stays connected but stops beating."""
        clock = asyncio.get_running_loop().time  # monotonic, unlike the time of day
        async with asyncio.timeout(HEARTBEAT_TIMEOUT) as deadline:
            async for raw in ws:
                match decide_robot(raw, self._view(ws).own_session):
                    case Heartbeat():
                        deadline.reschedule(clock() + HEARTBEAT_TIMEOUT)
                    case Ignore():
                        log.warning("ignored %.80r from a robot", raw)
                    case progress:
                        if self.session:
                            self.session.record("robot", progress)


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
    exit_cleanly_when_told_to()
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
