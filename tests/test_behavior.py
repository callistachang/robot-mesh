"""Input validation, discovery, readiness and latency statistics."""

import pytest

from benchmarks.latency import percentile, report
from cloud_service.core import (
    find_connection_problem,
    find_registration_problem,
    robot_statuses,
)
from cloud_service.player import process
from cloud_service.session import Session
from common.mesh import find_missing_peers, peer_subscriptions
from common.protocol import ProtocolError, decode


@pytest.mark.parametrize("raw", ["", "{", b"\xff", "[]", "{}", '{"type": 1}'])
def test_invalid_control_messages(raw: str | bytes) -> None:
    with pytest.raises(ProtocolError):
        decode(raw)


@pytest.mark.parametrize(
    "robot_id", ["a.b", "a b", "*", ">", "r1/sensor", "r1\n", "", "r" * 65, None]
)
def test_invalid_robot_ids(robot_id: object) -> None:
    assert find_registration_problem(robot_id, set())


@pytest.mark.parametrize("busy_robot", [None, "r2"])
def test_list_matches_admission(busy_robot: str | None) -> None:
    robots = {"r3", "r1", "r2"}
    statuses = robot_statuses(robots, busy_robot)
    assert list(statuses) == ["r1", "r2", "r3"]
    for robot_id, status in statuses.items():
        selectable = find_connection_problem(robot_id, robots, busy_robot) is None
        assert (status == "available") is selectable
        assert (status == "busy") is (robot_id == busy_robot)


def test_only_current_session_reports_count() -> None:
    session = Session("r1", members={})
    for kind in ("ready", "stopped", "failed"):
        session.handle_report("robot", {"type": kind, "session": "old"})
    assert not session.ready["robot"].is_set()
    assert not session.stopped["robot"].is_set()
    assert not session.ended.is_set()


def test_readiness_requires_correct_robot_session_and_subjects() -> None:
    routes = [
        {"remote_name": "player-s1", "subscriptions_list": ["robot/r1/sensor"]},
        {
            "remote_name": "player-s1",
            "subscriptions_list": ["robot/r1/status", "robot/r1/command"],
        },
        {
            "remote_name": "user-s1",
            "subscriptions_list": [
                "robot/r2/sensor",
                "robot/r1/status",
                "robot/r1/processed",
            ],
        },
        {"remote_name": "user-old", "subscriptions_list": ["robot/r1/sensor"]},
    ]
    assert find_missing_peers("robot", "s1", "r1", {"routes": routes}) == [
        "user-s1 on robot/r1/sensor"
    ]
    assert peer_subscriptions({"routes": None}) == {}


@pytest.mark.parametrize(
    "data", [b'{"state":"25"}', b'{"state":true}', b'{"state":NaN}', b"{}", b"[]", b"{"]
)
def test_player_skips_bad_readings(data: bytes) -> None:
    assert process(data, threshold=30) is None


def test_benchmark_counts_timeouts_separately() -> None:
    times = list(map(float, range(100, 0, -1)))
    assert percentile(times, 50) == 50
    assert percentile(times, 95) == 95
    assert "attempts   102" in report(times, 2)
    assert "ms" not in report([], 5)
