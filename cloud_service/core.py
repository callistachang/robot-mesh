"""What the cloud decides. Pure functions, no sockets, clocks or logging."""

from collections.abc import Collection
from dataclasses import dataclass

from common.protocol import ProtocolError, decode, encode, is_robot_id


@dataclass(frozen=True)
class Reply:
    """Send this message and keep listening."""

    message: str


@dataclass(frozen=True)
class Refuse:
    """Say why this robot cannot register, then hang up."""

    reason: str


@dataclass(frozen=True)
class Admit:
    """Register this robot and start watching its heartbeats."""

    robot_id: str


def decide(raw: str | bytes, registered: Collection[str]) -> Reply | Refuse | Admit:
    """Choose what to do with a message from a user or a robot not yet registered."""
    try:
        message = decode(raw)
    except ProtocolError as error:
        return Reply(encode("error", message=str(error)))
    match message["type"]:
        case "list":
            return Reply(encode("robots", robots=sorted(registered)))
        case "register":
            robot_id = message.get("robot_id")
            if not is_robot_id(robot_id):
                return Refuse("robot_id must be 1 to 64 letters, digits, '_' or '-'")
            if robot_id in registered:
                return Refuse(f"robot {robot_id} is already registered")
            return Admit(robot_id)
        case kind:
            return Reply(encode("error", message=f"unknown message type {kind!r}"))


def is_heartbeat(raw: str | bytes) -> bool:
    try:
        return decode(raw)["type"] == "heartbeat"
    except ProtocolError:
        return False
