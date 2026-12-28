"""Register one simulated robot with the cloud and join sessions on request."""

import asyncio
import logging
import os
import sys
from contextlib import suppress

from websockets.asyncio.client import ClientConnection
from websockets.exceptions import ConnectionClosed, InvalidURI, WebSocketException

from common.channel import Channel
from common.member import Member, connect_to_cloud
from common.protocol import ProtocolError, decode, encode
from common.tasks import exit_cleanly_when_told_to
from robot.core import Execute, Reject, decide
from robot.simulator import FakeJetBot

ROBOT_ID = os.getenv("ROBOT_ID", "r1")
CLOUD_URL = os.getenv("CLOUD_URL", "ws://127.0.0.1:8000")
HEARTBEAT_INTERVAL = float(os.getenv("HEARTBEAT_INTERVAL", "2"))  # seconds
RECONNECT_DELAY = float(os.getenv("RECONNECT_DELAY", "2"))
SENSOR_INTERVAL = float(os.getenv("SENSOR_INTERVAL", "1"))

log = logging.getLogger("robot")


class RegistrationError(RuntimeError):
    """The cloud refused to register this robot."""


class RobotMember(Member):
    """Drives the JetBot and reports its sensor during a session."""

    def __init__(self, ws: ClientConnection, jetbot: FakeJetBot) -> None:
        super().__init__("robot", ws)
        self._jetbot = jetbot

    async def receive(self, channel: Channel, topic: str, data: bytes) -> None:
        if topic != "command":
            return
        match decide(data):
            case Execute(command, details):
                if command == "forward":
                    self._jetbot.forward()
                else:
                    self._jetbot.stop()
                log.info("motors at %.1f", self._jetbot.left_motor.value)
                await channel.announce("executed", **details)
            case Reject(details):
                await channel.announce("rejected", **details)

    async def work(self, channel: Channel) -> None:
        while True:
            await channel.publish("sensor", {"state": self._jetbot.read_sensor()})
            await asyncio.sleep(SENSOR_INTERVAL)

    def finish(self) -> None:
        self._jetbot.stop()  # nobody is left to stop it
        log.info("session over, motors stopped")


async def run(robot_id: str, cloud_url: str, jetbot: FakeJetBot) -> None:
    """Stay registered with the cloud, reconnecting whenever that fails."""
    welcomed = False
    while True:
        try:
            async with connect_to_cloud(cloud_url) as ws:
                await _register(ws, robot_id)
                log.info("%s registered with %s", robot_id, cloud_url)
                welcomed = True
                await _serve_sessions(ws, jetbot)
        except InvalidURI:
            raise  # trying again won't fix a typo
        except RegistrationError as error:
            if not welcomed:
                raise
            # The cloud may not have noticed yet that our old connection is gone.
            problem: Exception = error
        except (OSError, WebSocketException, ProtocolError) as error:
            problem = error
        log.warning("no cloud, %s, next try in %g s", problem, RECONNECT_DELAY)
        await asyncio.sleep(RECONNECT_DELAY)


async def _register(ws: ClientConnection, robot_id: str) -> None:
    await ws.send(encode("register", robot_id=robot_id))
    reply = decode(await ws.recv())
    if reply["type"] != "registered":
        raise RegistrationError(reply.get("message", "registration refused"))


async def _serve_sessions(ws: ClientConnection, jetbot: FakeJetBot) -> None:
    """Follow the cloud's instructions until the connection fails."""
    member = RobotMember(ws, jetbot)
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
                    member.activate()
    finally:
        heartbeats.cancel()
        await member.leave()


async def _send_heartbeats(ws: ClientConnection) -> None:
    with suppress(ConnectionClosed):  # the reader sees this too and ends
        while True:
            await ws.send(encode("heartbeat"))
            await asyncio.sleep(HEARTBEAT_INTERVAL)


def main() -> None:
    exit_cleanly_when_told_to()
    logging.basicConfig(level=logging.INFO, format="[%(name)s] %(message)s")
    try:
        asyncio.run(run(ROBOT_ID, CLOUD_URL, FakeJetBot()))
    except KeyboardInterrupt:
        pass
    except RegistrationError as error:
        sys.exit(f"[robot] {error}")
    except InvalidURI as error:
        sys.exit(f"[robot] {error}")


if __name__ == "__main__":
    main()
