"""Register one simulated robot with the cloud and join sessions on request."""

import asyncio
import logging
import os
import signal
import sys
from contextlib import suppress
from dataclasses import dataclass, field

import nats.errors
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed, InvalidURI, WebSocketException

from common.channel import Channel
from common.member import Member
from common.protocol import KEEPALIVE, ProtocolError, decode, encode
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


class MotorFault(RuntimeError):
    """The motors did not take an order to stop, so they may still be running."""


@dataclass
class RobotMember(Member):
    """Drives the JetBot and reports its sensor during a session."""

    jetbot: FakeJetBot
    may_move: bool = field(default=False, init=False)  # only while `work` runs

    async def receive(self, channel: Channel, topic: str, data: bytes) -> None:
        if topic != "command":
            return
        match decide(data, self.may_move):
            case Reject(details):
                await channel.announce("rejected", **details)
            case Execute(command, details):
                try:
                    self._drive(command)
                except MotorFault as fault:
                    with suppress(nats.errors.Error):  # must not replace the fault
                        await channel.announce("failed", **details, reason=str(fault))
                    raise  # ends the session
                except Exception as error:  # but the motors did stop
                    await channel.announce("failed", **details, reason=str(error))
                else:
                    log.info("motors at %.1f", self.jetbot.left_motor.value)
                    await channel.announce("executed", **details)

    async def work(self, channel: Channel) -> None:
        await channel.catch_up()  # refuse what was sent before the session was active
        self._stop_motors()  # don't start with motors that won't stop
        self.may_move = True
        try:
            await self.ws.send(encode("accepting", session=channel.session))
            while True:
                await channel.publish("sensor", {"state": self.jetbot.read_sensor()})
                await asyncio.sleep(SENSOR_INTERVAL)
        finally:
            self.may_move = False

    def finish(self) -> None:
        self._stop_motors()  # nobody is left to stop them
        log.info("session over, motors stopped")

    def _drive(self, command: str) -> None:
        if command == "stop":
            self._stop_motors()
            return
        try:
            self.jetbot.forward()
        except Exception as error:  # perhaps after starting one of the two motors
            log.exception("forward failed, stopping the motors")
            try:
                self._stop_motors()
            except MotorFault as fault:
                raise MotorFault(f"{error}; {fault}") from error
            raise

    def _stop_motors(self) -> None:
        try:
            self.jetbot.stop()
        except Exception as error:
            raise MotorFault(f"motors may still be running, {error}") from error


async def run(robot_id: str, cloud_url: str, jetbot: FakeJetBot) -> None:
    """Stay registered with the cloud, reconnecting whenever that fails."""
    welcomed = False
    while True:
        try:
            async with connect(
                cloud_url,
                ping_interval=KEEPALIVE,
                ping_timeout=KEEPALIVE,
                close_timeout=KEEPALIVE,
            ) as ws:
                await _register(ws, robot_id)
                log.info("%s registered with %s", robot_id, cloud_url)
                welcomed = True
                await _serve_sessions(ws, jetbot)
        except (RegistrationError, OSError, WebSocketException, ProtocolError) as error:
            # Trying again won't fix a typo, or an ID that was taken from the start.
            # But after a dropped connection, the cloud may still remember the old
            # one for a few seconds and refuse us until then.
            taken = isinstance(error, RegistrationError) and not welcomed
            if taken or isinstance(error, InvalidURI):
                raise
            log.warning("no cloud, %s, next try in %g s", error, RECONNECT_DELAY)
        await asyncio.sleep(RECONNECT_DELAY)


async def _register(ws: ClientConnection, robot_id: str) -> None:
    await ws.send(encode("register", robot_id=robot_id))
    reply = decode(await ws.recv())
    if reply["type"] != "registered":
        raise RegistrationError(reply.get("message", "registration refused"))


async def _serve_sessions(ws: ClientConnection, jetbot: FakeJetBot) -> None:
    """Follow the cloud's instructions until the connection fails."""
    member = RobotMember("robot", ws, jetbot)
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
    # `kill` and a closed terminal should clean up just like Ctrl+C. A program that a
    # script starts with `&` ignores Ctrl+C, so turn that back on first.
    signal.signal(signal.SIGINT, signal.default_int_handler)
    signal.signal(signal.SIGTERM, lambda *_: signal.raise_signal(signal.SIGINT))
    signal.signal(signal.SIGHUP, lambda *_: signal.raise_signal(signal.SIGINT))
    logging.basicConfig(level=logging.INFO, format="[%(name)s] %(message)s")
    try:
        asyncio.run(run(ROBOT_ID, CLOUD_URL, FakeJetBot()))
    except KeyboardInterrupt:
        pass
    except (RegistrationError, InvalidURI) as error:
        sys.exit(f"[robot] {error}")


if __name__ == "__main__":
    main()
