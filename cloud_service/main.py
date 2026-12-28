"""Track connected robots and tell users about them."""

import asyncio
import logging
import os
import sys

from websockets.asyncio.server import ServerConnection, serve
from websockets.exceptions import ConnectionClosedError

from cloud_service.core import Admit, Refuse, Reply, decide, is_heartbeat
from common.protocol import encode

HOST = os.getenv("CLOUD_BIND", "127.0.0.1")
PORT = int(os.getenv("CLOUD_PORT", "8000"))
HEARTBEAT_TIMEOUT = float(os.getenv("HEARTBEAT_TIMEOUT", "6"))  # seconds

log = logging.getLogger("cloud")


class Cloud:
    def __init__(self) -> None:
        self.robots: dict[str, ServerConnection] = {}

    async def handle(self, ws: ServerConnection) -> None:
        """Serve one connection. A robot registers, any other client is a user."""
        try:
            async for raw in ws:
                match decide(raw, self.robots):
                    case Reply(message):
                        await ws.send(message)
                    case Refuse(reason):
                        log.warning("refused a robot, %s", reason)
                        await ws.send(encode("error", message=reason))
                        return
                    case Admit(robot_id):
                        await self._keep_registered(ws, robot_id)
                        return
        except ConnectionClosedError:
            pass  # the client vanished before registering, nothing to clean up

    async def _keep_registered(self, ws: ServerConnection, robot_id: str) -> None:
        """Keep a robot listed for as long as its heartbeats arrive."""
        # Nothing has yielded to the event loop since decide() found the ID free,
        # so no other connection can have claimed it.
        self.robots[robot_id] = ws
        log.info("%s registered", robot_id)
        reason = "disconnected"
        try:
            await ws.send(encode("registered"))
            await _read_until_silent(ws)
        except ConnectionClosedError:
            reason = "connection lost"
        except TimeoutError:
            reason = "heartbeat expired"
        finally:
            del self.robots[robot_id]
            log.info("%s removed, %s", robot_id, reason)
        await ws.close(reason=reason)  # last, a frozen robot is slow to close


async def _read_until_silent(ws: ServerConnection) -> None:
    """Read from a robot. TimeoutError if it stays connected but stops beating."""
    clock = asyncio.get_running_loop().time  # monotonic, unlike the time of day
    async with asyncio.timeout(HEARTBEAT_TIMEOUT) as deadline:
        async for raw in ws:
            if is_heartbeat(raw):
                deadline.reschedule(clock() + HEARTBEAT_TIMEOUT)
            else:
                log.warning("ignored %.80r from a robot", raw)


async def run() -> None:
    async with serve(Cloud().handle, HOST, PORT) as server:
        log.info("listening on ws://%s:%d", HOST, PORT)
        await server.serve_forever()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="[cloud] %(message)s")
    logging.getLogger("websockets").setLevel(logging.WARNING)
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        pass
    except OSError as error:
        sys.exit(f"[cloud] cannot listen on {HOST}:{PORT}: {error}")


if __name__ == "__main__":
    main()
