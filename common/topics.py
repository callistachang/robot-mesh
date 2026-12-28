"""Who publishes and receives what. Pure functions, no NATS connection."""

from common.topology import PORTS, name_for, peer_subscriptions

ROLES = frozenset(PORTS)
PUBLISHERS = {
    "sensor": {"robot"},
    "processed": {"player"},
    "command": {"user"},
    "status": ROLES,
}
# Player only observes commands. Robot alone executes them.
SUBSCRIBERS = {
    "sensor": {"player", "user"},
    "processed": {"user"},
    "command": {"robot", "player"},
    "status": ROLES,
}


def subject(robot_id: str, topic: str) -> str:
    return f"robot/{robot_id}/{topic}"


def received_by(role: str) -> list[str]:
    return [topic for topic, roles in SUBSCRIBERS.items() if role in roles]


def missing(role: str, session: str, robot_id: str, routez: bytes) -> list[str]:
    """What this role's server must still learn before the role may publish.

    NATS silently drops a message nobody is known to want, so a sender waits until
    every receiver of every topic it publishes shows up in its own server's report.
    """
    seen = peer_subscriptions(routez)
    absent = []
    for peer in sorted(ROLES - {role}):
        name = name_for(peer, session)
        if name not in seen:
            absent.append(name)
            continue
        for topic, publishers in PUBLISHERS.items():
            if role in publishers and peer in SUBSCRIBERS[topic]:
                if subject(robot_id, topic) not in seen[name]:
                    absent.append(f"{name} on {subject(robot_id, topic)}")
    return absent
