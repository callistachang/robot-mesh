"""Player, the cloud's own side of the triangle. Classifies sensor readings.

Player runs inside the cloud program, because labelling a number doesn't need its own
process. Its NATS server has one.
"""

import json
import logging
import math
import os
from typing import Any

from common.channel import Channel

# Assumption: a `state` below 30 is "normal", and anything else is "high".
THRESHOLD = float(os.getenv("THRESHOLD", "30"))

log = logging.getLogger("player")


def process(data: bytes, threshold: float) -> dict[str, Any] | None:
    """Classify one reading. None if it isn't a usable number."""
    try:
        state = json.loads(data)["state"]
    except (ValueError, KeyError, TypeError):
        return None
    if isinstance(state, bool) or not isinstance(state, int | float):
        return None
    if not math.isfinite(state):
        return None
    return {"state": state, "status": "normal" if state < threshold else "high"}


async def receive(channel: Channel, topic: str, data: bytes) -> None:
    if topic != "sensor":
        return  # commands and status are only observed, and already logged
    result = process(data, THRESHOLD)
    if result:
        await channel.publish("processed", result)
    else:
        log.warning("ignored an unusable reading")
