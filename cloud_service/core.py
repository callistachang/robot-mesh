"""What the cloud decides. Pure functions, no sockets, clocks or logging."""

from collections.abc import Collection
from dataclasses import dataclass
from typing import Any

from common.protocol import ProtocolError, decode, encode, is_robot_id


@dataclass(frozen=True)
class View:
    """What the cloud knows when a message arrives."""

    robots: Collection[str] = ()
    busy_robot: str | None = None  # the robot in the one active session
    own_session: str | None = None  # the session its sender takes part in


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


@dataclass(frozen=True)
class Open:
    """Start a session between this user and this robot."""

    robot_id: str


@dataclass(frozen=True)
class Close:
    """End the session this user is in."""


@dataclass(frozen=True)
class Ready:
    """The sender's server is linked to both others."""


@dataclass(frozen=True)
class Failed:
    """The sender could not start or link its server."""

    reason: str


@dataclass(frozen=True)
class Stopped:
    """The sender's server is gone."""


@dataclass(frozen=True)
class Heartbeat:
    """The sender is alive."""


@dataclass(frozen=True)
class Ignore:
    """Nothing to do, such as a late message from an earlier session."""


Progress = Ready | Failed | Stopped


def decide(
    raw: str | bytes, view: View
) -> Reply | Refuse | Admit | Open | Close | Progress | Ignore:
    """Choose what to do with a message from a user or a robot not yet registered."""
    try:
        message = decode(raw)
    except ProtocolError as error:
        return _error(str(error))
    match message["type"]:
        case "list":
            robots = {
                robot_id: "busy" if robot_id == view.busy_robot else "available"
                for robot_id in sorted(view.robots)
            }
            return Reply(encode("robots", robots=robots))
        case "register":
            return _register(message.get("robot_id"), view)
        case "connect":
            return _connect(message.get("robot_id"), view)
        case "disconnect":
            return Close() if view.own_session else _error("you are not connected")
        case "ready" | "failed" | "stopped":
            return _progress(message, view.own_session)
        case kind:
            return _error(f"unknown message type {kind!r}")


def decide_robot(
    raw: str | bytes, own_session: str | None
) -> Heartbeat | Progress | Ignore:
    """Choose what to do with a message from a registered robot."""
    try:
        message = decode(raw)
    except ProtocolError:
        return Ignore()
    if message["type"] == "heartbeat":
        return Heartbeat()
    return _progress(message, own_session)


def _register(robot_id: object, view: View) -> Refuse | Admit:
    if not is_robot_id(robot_id):
        return Refuse("robot_id must be 1 to 64 letters, digits, '_' or '-'")
    if robot_id in view.robots:
        return Refuse(f"robot {robot_id} is already registered")
    return Admit(robot_id)


def _connect(robot_id: object, view: View) -> Reply | Open:
    if not is_robot_id(robot_id) or robot_id not in view.robots:
        return _error(f"no robot called {robot_id} is connected")
    if view.busy_robot:
        return _error(f"busy with a session on {view.busy_robot}, try again later")
    return Open(robot_id)


def _progress(message: dict[str, Any], own_session: str | None) -> Progress | Ignore:
    if own_session is None or message.get("session") != own_session:
        return Ignore()
    match message["type"]:
        case "ready":
            return Ready()
        case "failed":
            return Failed(str(message.get("reason", "no reason given")))
        case "stopped":
            return Stopped()
    return Ignore()


def _error(text: str) -> Reply:
    return Reply(encode("error", message=text))
