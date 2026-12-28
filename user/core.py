"""What the operator typed and what the cloud said. Pure functions, no terminal."""

from dataclasses import dataclass
from typing import Any

from common.protocol import encode

HELP = "Commands: list, connect ROBOT_ID, forward, stop, disconnect, quit"


@dataclass(frozen=True)
class Ask:
    """Send this message to the cloud and wait for the answer."""

    message: str


@dataclass(frozen=True)
class Drive:
    """Publish this command to the robot over the mesh."""

    payload: dict[str, Any]


@dataclass(frozen=True)
class Say:
    """Nothing to send, only something to show."""

    text: str


@dataclass(frozen=True)
class Quit:
    pass


def parse(line: str) -> Ask | Drive | Say | Quit:
    """Choose what a typed line asks for. No line at all means Ctrl+D."""
    if not line:
        return Quit()
    match line.split():
        case ["quit"]:
            return Quit()
        case ["list"]:
            return Ask(encode("list"))
        case ["connect", robot_id]:
            return Ask(encode("connect", robot_id=robot_id))
        case ["disconnect"]:
            return Ask(encode("disconnect"))
        case ["forward" | "stop" as command]:
            return Drive({"command": command})
        case []:
            return Say("")
    return Say(f"Unknown command. {HELP}")


def describe(message: dict[str, Any]) -> str:
    """A message from the cloud in words."""
    match message:
        case {"type": "robots", "robots": {**robots}}:
            lines = [f"{robot_id} {status}" for robot_id, status in robots.items()]
            return "\n".join(lines) or "No robots connected."
        case {"type": "active", "robot_id": robot_id}:
            return f"Connected to {robot_id}. All three servers are linked."
        case {"type": "disconnected", "reason": reason}:
            return f"Session over, {reason}."
        case {"type": "error", "message": text}:
            return f"Error, {text}."
    return f"Unexpected message from the cloud, {message}"
