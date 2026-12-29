"""Register the simulated robot and operate it during cloud sessions."""

import asyncio
import json
import logging
import os
import sys
from contextlib import suppress

from websockets.asyncio.client import ClientConnection
from websockets.exceptions import ConnectionClosed, InvalidURI, WebSocketException

from common.channel import Channel
from common.member import Member
from common.protocol import ProtocolError, decode, encode
from common.runtime import (
    CLOUD_URL,
    ROBOT_ID,
    connect_cloud,
    install_signal_handlers,
    stop_task,
)
from robot.simulator import FakeJetBot

HEARTBEAT_INTERVAL = float(os.getenv("HEARTBEAT_INTERVAL", "2"))
RECONNECT_DELAY = float(os.getenv("RECONNECT_DELAY", "2"))
SENSOR_INTERVAL = float(os.getenv("SENSOR_INTERVAL", "1"))

log = logging.getLogger("robot")


class RegistrationError(RuntimeError):
    pass


class RobotMember(Member):
    """Drives the JetBot and reports its sensor during a session.

    Assumption: `forward` means "drive until told to stop", because the brief gives no
    distance or duration. So the robot also stops itself whenever a session ends.
    """

    def __init__(self, ws: ClientConnection, jetbot: FakeJetBot) -> None:
        super().__init__("robot", ws)
        self.jetbot = jetbot

    async def receive(self, channel: Channel, topic: str, data: bytes) -> None:
        # Robot doesn't check that the session is active, because the user program only
        # takes commands after it has printed "Connected".
        if topic != "command":
            return
        try:
            message = json.loads(data)
        except ValueError:
            message = None
        if not isinstance(message, dict):
            await channel.publish_status("rejected", reason="expected a JSON object")
            return

        command = message.get("command")
        details = {"command": command}
        if "id" in message:
            details["id"] = message["id"]
        try:
            match command:
                case "forward":
                    self.jetbot.forward()
                case "stop":
                    self.jetbot.stop()
                case _:
                    reason = "unsupported command"
                    await channel.publish_status("rejected", **details, reason=reason)
                    return
        except Exception as error:
            # Assumption: a hardware error ends the session, because we can't know what
            # the motors are doing. Leaving the session stops them.
            await channel.publish_status("failed", **details, reason=str(error))
            raise
        log.info("motors at %.1f", self.jetbot.left_motor.value)
        await channel.publish_status("executed", **details)

    async def run_while_active(self, channel: Channel) -> None:
        while True:
            await channel.publish("sensor", {"state": self.jetbot.read_sensor()})
            await asyncio.sleep(SENSOR_INTERVAL)

    async def take_part(self, channel: Channel) -> None:
        try:
            await super().take_part(channel)
        finally:  # however the session ended, nobody is left to stop the motors
            self.jetbot.stop()
            log.info("session over, motors stopped")


async def send_heartbeats(ws: ClientConnection) -> None:
    with suppress(ConnectionClosed):
        while True:
            await ws.send(encode("heartbeat"))
            await asyncio.sleep(HEARTBEAT_INTERVAL)


async def follow_cloud(ws: ClientConnection, jetbot: FakeJetBot) -> None:
    """Do what the cloud says until the connection closes."""
    member = RobotMember(ws, jetbot)
    heartbeats = asyncio.create_task(send_heartbeats(ws))
    try:
        while True:
            await member.handle_cloud_message(decode(await ws.recv()))
    finally:
        await member.leave_session()
        await stop_task(heartbeats)


async def run(robot_id: str, cloud_url: str, jetbot: FakeJetBot) -> None:
    """Stay registered with the cloud, reconnecting whenever the connection fails."""
    registered_before = False
    while True:
        try:
            async with connect_cloud(cloud_url) as ws:
                await ws.send(encode("register", robot_id=robot_id))
                reply = decode(await ws.recv())
                if reply["type"] != "registered":
                    reason = reply.get("message", "registration refused")
                    if not registered_before:
                        raise RegistrationError(reason)
                    # After a network drop our previous registration may still exist.
                    log.warning("registration refused, %s", reason)
                else:
                    registered_before = True
                    log.info("%s registered with %s", robot_id, cloud_url)
                    await follow_cloud(ws, jetbot)
        except InvalidURI:
            raise
        except (OSError, WebSocketException, ProtocolError) as error:
            log.warning("no cloud, %s, next try in %g s", error, RECONNECT_DELAY)
        await asyncio.sleep(RECONNECT_DELAY)


if __name__ == "__main__":
    install_signal_handlers()
    logging.basicConfig(level=logging.INFO, format="[%(name)s] %(message)s")
    try:
        asyncio.run(run(ROBOT_ID, CLOUD_URL, FakeJetBot()))
    except KeyboardInterrupt:
        pass
    except (RegistrationError, InvalidURI) as error:
        sys.exit(f"[robot] {error}")
