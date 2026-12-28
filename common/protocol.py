"""JSON messages exchanged with the cloud over WebSocket."""

import json
import os
import re
from typing import Any, TypeGuard

# IDs become part of NATS subjects, where dots, spaces, `*` and `>` are special
# and our own topics use `/` as the separator.
ROBOT_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")

# WebSocket pings are answered by the library, so an unanswered one means the other
# program is frozen or unreachable. Used as the interval between pings, the time to
# wait for an answer, and the time to wait for a goodbye before hanging up.
KEEPALIVE = float(os.getenv("KEEPALIVE", "2"))  # seconds


class ProtocolError(ValueError):
    """The other side sent something that is not one of our messages."""


def encode(kind: str, **fields: Any) -> str:
    return json.dumps({"type": kind, **fields})


def decode(raw: str | bytes) -> dict[str, Any]:
    """Parse a message, guaranteeing an object with a text `type`."""
    try:
        message = json.loads(raw)
    except ValueError as error:
        raise ProtocolError(f"not JSON: {error}") from None
    if not isinstance(message, dict) or not isinstance(message.get("type"), str):
        raise ProtocolError("expected a JSON object with a text 'type'")
    return message


def is_robot_id(value: object) -> TypeGuard[str]:
    return isinstance(value, str) and ROBOT_ID.fullmatch(value) is not None
