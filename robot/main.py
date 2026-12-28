"""Register one simulated robot with the cloud and join sessions on request."""

import asyncio
import logging
import os
import sys
from contextlib import suppress

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed, WebSocketException

from common.member import Member
from common.protocol import ProtocolError, decode, encode

ROBOT_ID = os.getenv("ROBOT_ID", "r1")
CLOUD_URL = os.getenv("CLOUD_URL", "ws://127.0.0.1:8000")
HEARTBEAT_INTERVAL = float(os.getenv("HEARTBEAT_INTERVAL", "2"))  # seconds

log = logging.getLogger("robot")


class RegistrationError(RuntimeError):
    """The cloud refused to register this robot."""


async def run(robot_id: str, cloud_url: str) -> None:
    async with connect(cloud_url) as ws:
        await ws.send(encode("register", robot_id=robot_id))
        reply = decode(await ws.recv())
        if reply["type"] != "registered":
            raise RegistrationError(reply.get("message", "registration refused"))
        log.info("%s registered with %s", robot_id, cloud_url)

        member = Member("robot", ws)
        heartbeats = asyncio.create_task(_send_heartbeats(ws))
        try:
            while True:
                message = decode(await ws.recv())
                match message["type"]:
                    case "start":
                        await member.start(message)
                    case "stop":
                        await member.stop(message)
                    case "active":
                        log.info("session active")
        finally:
            heartbeats.cancel()
            await member.leave()


async def _send_heartbeats(ws: ClientConnection) -> None:
    with suppress(ConnectionClosed):  # the reader sees this too and ends
        while True:
            await ws.send(encode("heartbeat"))
            await asyncio.sleep(HEARTBEAT_INTERVAL)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="[robot] %(message)s")
    try:
        asyncio.run(run(ROBOT_ID, CLOUD_URL))
    except KeyboardInterrupt:
        pass
    except RegistrationError as error:
        sys.exit(f"[robot] {error}")
    except (OSError, WebSocketException, ProtocolError) as error:
        sys.exit(f"[robot] lost or could not reach {CLOUD_URL}: {error}")


if __name__ == "__main__":
    main()
