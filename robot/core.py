"""What Robot makes of a command. Pure functions, no motors or network."""

import json
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class Execute:
    command: str
    details: dict[str, Any]  # what to report once the motors have obeyed


@dataclass(frozen=True)
class Reject:
    details: dict[str, Any]


def decide(data: bytes, may_move: bool) -> Execute | Reject:
    """Accept `forward` or `stop`, with an optional `id` that is echoed back.

    Stopping is always safe, so only `forward` depends on `may_move`.
    """
    try:
        message = json.loads(data)
    except ValueError:
        return Reject({"reason": "not JSON"})
    if not isinstance(message, dict):
        return Reject({"reason": "not a JSON object"})
    details = {"command": message.get("command")}
    if "id" in message:
        details["id"] = message["id"]
    match message.get("command"):
        case "forward" if not may_move:
            return Reject({**details, "reason": "the session is not active"})
        case "forward" | "stop" as command:
            return Execute(command, details)
    return Reject({**details, "reason": "unsupported command"})
