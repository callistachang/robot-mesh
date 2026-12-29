"""JSON messages exchanged with the cloud over WebSocket.

Assumption: the brief doesn't say how the cloud talks to Robot and User. We use
WebSocket, because it works before any NATS server is running and shows when somebody
has left.
"""

import json
import re
from typing import Any

# IDs become part of NATS subjects, where dots, spaces, `*` and `>` are special
# and our own topics use `/` as the separator.
ROBOT_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")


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


def is_robot_id(value: object) -> bool:
    return isinstance(value, str) and ROBOT_ID.fullmatch(value) is not None
