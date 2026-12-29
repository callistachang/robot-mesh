"""The cloud's rules. Pure functions, no sockets, clocks or logging."""

from collections.abc import Collection
from itertools import count

from common.protocol import is_robot_id


def find_registration_problem(robot_id: object, robots: Collection[str]) -> str | None:
    """The reason a robot can't register, or None if it can."""
    if not is_robot_id(robot_id):
        return "robot_id must be 1 to 64 letters, digits, '_' or '-'"
    if robot_id in robots:
        # The first robot keeps the ID. A duplicate can't take it over.
        return f"robot {robot_id} is already registered"
    return None


def find_connection_problem(
    robot_id: object,
    robots: Collection[str],
    busy_robots: Collection[str],
    current_robot: str | None,
) -> str | None:
    """The reason a user can't start a session with a robot, or None if they can.

    `current_robot` is the one this user already has a session with.
    """
    if current_robot:
        return f"your session with {current_robot} is still open, disconnect first"
    if not is_robot_id(robot_id) or robot_id not in robots:
        return f"no robot called {robot_id} is connected"
    if robot_id in busy_robots:
        return f"{robot_id} is busy with another user, try again later"
    return None


def robot_statuses(
    robots: Collection[str], busy_robots: Collection[str]
) -> dict[str, str]:
    """What to tell a user who asks for the list."""
    return {
        robot_id: "busy" if robot_id in busy_robots else "available"
        for robot_id in sorted(robots)
    }


def lowest_free_slot(used: Collection[int]) -> int:
    """Slots are reused, so ports stay low and predictable."""
    return next(slot for slot in count() if slot not in used)
