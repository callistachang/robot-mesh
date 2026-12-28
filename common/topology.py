"""Who is in the triangle and where. Pure functions, no processes or sockets."""

import json
from dataclasses import dataclass


@dataclass(frozen=True)
class Ports:
    client: int
    route: int
    monitor: int


# The three servers may share one machine, so none of these overlap.
PORTS = {
    "player": Ports(14222, 16222, 18222),
    "robot": Ports(14223, 16223, 18223),
    "user": Ports(14224, 16224, 18224),
}


def ports_for(role: str, offset: int) -> Ports:
    base = PORTS[role]
    return Ports(base.client + offset, base.route + offset, base.monitor + offset)


def name_for(role: str, session: str) -> str:
    """Unique per launch, so our server can't be mistaken for any other."""
    return f"{role}-{session}"


def server_name(greeting: bytes) -> str | None:
    """Name in the `INFO {...}` line NATS sends on connect, None if it isn't one."""
    kind, _, body = greeting.partition(b" ")
    if kind != b"INFO":
        return None
    try:
        return json.loads(body).get("server_name")
    except ValueError:
        return None


def peer_subscriptions(routez: bytes) -> dict[str, set[str]]:
    """Subjects each linked server wants, from a /routez report.

    NATS opens several sockets to each peer and lists the subjects on one of them,
    so entries with the same name are merged.
    """
    try:
        routes = json.loads(routez).get("routes") or []
    except ValueError:
        return {}
    peers: dict[str, set[str]] = {}
    for route in routes:
        if "remote_name" in route:
            subjects = peers.setdefault(route["remote_name"], set())
            subjects.update(route.get("subscriptions_list") or [])
    return peers
