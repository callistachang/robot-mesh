"""The cloud's rules. Pure functions, no sockets, clocks or logging."""

from collections.abc import Collection

from common.protocol import is_robot_id


def find_registration_problem(robot_id: object, robots: Collection[str]) -> str | None:
    """The reason a robot can't register, or None if it can."""
    if not is_robot_id(robot_id):
        return "robot_id must be 1 to 64 letters, digits, '_' or '-'"
    if robot_id in robots:
        # Assumption: the first robot keeps the ID. A duplicate can't take it over.
        return f"robot {robot_id} is already registered"
    return None


def find_connection_problem(
    robot_id: object, robots: Collection[str], busy_robot: str | None
) -> str | None:
    """The reason a user can't start a session with a robot, or None if they can."""
    if not is_robot_id(robot_id) or robot_id not in robots:
        return f"no robot called {robot_id} is connected"
    if busy_robot:
        return f"busy with a session on {busy_robot}, try again later"
    return None


def robot_statuses(robots: Collection[str], busy_robot: str | None) -> dict[str, str]:
    """What to tell a user. There is one session at a time, so it occupies them all."""
    others = "unavailable" if busy_robot else "available"
    return {
        robot_id: "busy" if robot_id == busy_robot else others
        for robot_id in sorted(robots)
    }
