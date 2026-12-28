"""What the operator typed and what the cloud said. Pure functions, no terminal."""

from typing import Any

from common.protocol import encode

HELP = "Commands: list, connect ROBOT_ID, disconnect, quit"


def to_request(line: str) -> str | None:
    """The message a typed line asks for, None if it isn't a command."""
    match line.split():
        case ["list"]:
            return encode("list")
        case ["connect", robot_id]:
            return encode("connect", robot_id=robot_id)
        case ["disconnect"]:
            return encode("disconnect")
    return None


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
