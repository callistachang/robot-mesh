"""The rules, tested as plain values. No servers, sockets or waiting."""

from dataclasses import astuple

import pytest

from benchmarks.latency import percentile, report
from cloud_service.core import (
    find_connection_problem,
    find_registration_problem,
    lowest_free_slot,
    robot_statuses,
)
from cloud_service.player import process
from common.mesh import BASE_PORTS, find_missing_peers, ports_for
from common.protocol import ProtocolError, decode

# Player


@pytest.mark.parametrize(
    "data, result",
    [
        (b'{"state": 25.5}', {"state": 25.5, "status": "normal"}),
        (b'{"state": 30}', {"state": 30, "status": "high"}),  # the threshold itself
        (b'{"state": "25.5"}', None),
        (b'{"state": NaN}', None),
        (b"{}", None),
        (b"not JSON", None),
    ],
)
def test_player_labels_readings_and_skips_bad_ones(
    data: bytes, result: dict[str, object] | None
) -> None:
    assert process(data, threshold=30) == result


# Cloud


@pytest.mark.parametrize(
    "robot_id, problem",
    [
        ("r2", None),
        ("r1", "robot r1 is already registered"),
        ("a.b", "robot_id must be"),  # dots, `*` and `>` are special in NATS topics
        ("*", "robot_id must be"),
        (None, "robot_id must be"),
    ],
)
def test_a_robot_needs_a_valid_and_unused_id(
    robot_id: str | None, problem: str | None
) -> None:
    found = find_registration_problem(robot_id, robots={"r1"})
    assert found is None if problem is None else problem in str(found)


@pytest.mark.parametrize(
    "robot_id, current_robot, problem",
    [
        ("r2", None, None),  # r1 being busy doesn't matter
        ("r9", None, "no robot called r9 is connected"),
        ("r1", None, "r1 is busy with another user, try again later"),
        ("r2", "r1", "your session with r1 is still open, disconnect first"),
    ],
)
def test_a_user_can_connect_to_one_free_robot(
    robot_id: str, current_robot: str | None, problem: str | None
) -> None:
    robots, busy = {"r1", "r2"}, {"r1"}
    assert find_connection_problem(robot_id, robots, busy, current_robot) == problem


def test_list_shows_which_robots_can_be_connected_to() -> None:
    robots = {"r2", "r1"}
    assert robot_statuses(robots, set()) == {"r1": "available", "r2": "available"}
    assert robot_statuses(robots, {"r1"}) == {"r1": "busy", "r2": "available"}


def test_sessions_that_overlap_never_share_a_port() -> None:
    assert [lowest_free_slot(used) for used in (set(), {0}, {1}, {0, 1})] == [
        0,
        1,
        0,
        2,
    ]
    ports = [
        port
        for slot in range(100)
        for role in BASE_PORTS
        for port in astuple(ports_for(role, slot))
    ]
    assert len(set(ports)) == len(ports)


# Messages and links


@pytest.mark.parametrize("raw", ["{", "[]", "{}", '{"type": 1}', b"\xff"])
def test_a_malformed_message_is_refused(raw: str | bytes) -> None:
    with pytest.raises(ProtocolError):
        decode(raw)


def test_robot_waits_until_both_peers_want_its_messages() -> None:
    def peer(name: str, *topics: str) -> dict[str, object]:
        subjects = [f"robot/r1/{topic}" for topic in topics]
        return {"remote_name": name, "subscriptions_list": subjects}

    player = peer("player-s1", "sensor", "command", "status")
    user = peer("user-s1", "sensor", "processed", "status")
    user_still_starting = peer("user-s1", "status")
    user_of_an_old_session = peer("user-s0", "sensor", "processed", "status")

    def missing(*routes: dict[str, object]) -> list[str]:
        return find_missing_peers("robot", "s1", "r1", {"routes": list(routes)})

    assert missing(player, user) == []
    assert missing(player, user_of_an_old_session) == ["user-s1"]
    assert missing(player, user_still_starting) == [
        "user-s1 on robot/r1/sensor",
        "user-s1 on robot/r1/processed",
    ]


# Benchmark


def test_benchmark_reports_percentiles_and_counts_timeouts() -> None:
    times = [float(n) for n in range(100, 0, -1)]
    assert percentile(times, 50) == 50
    assert percentile(times, 95) == 95
    lines = report(times, timeouts=2).splitlines()
    assert "attempts   102" in lines and "timeouts   2" in lines
