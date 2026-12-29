"""The functional core. Every decision, tested with plain values only.

The other test files cover the shell, with real sockets and processes.
"""

import asyncio
from typing import Any, cast

import pytest

from benchmarks.latency import Timer, percentile, report
from cloud_service.core import robot_statuses, why_not_connect, why_not_register
from cloud_service.player import process
from cloud_service.session import Session
from common.mesh import TOPICS, missing, peer_subscriptions
from common.protocol import ProtocolError, decode, encode, is_robot_id
from robot.core import Execute, Reject
from robot.core import decide as decide_command
from robot.simulator import READINGS, FakeJetBot
from user.core import HELP, Ask, Drive, Quit, Say, describe, parse

# Messages


def test_messages_survive_the_wire() -> None:
    message = {"type": "register", "robot_id": "r1"}
    assert decode(encode("register", robot_id="r1")) == message


@pytest.mark.parametrize("raw", ["", "{", b"\xff", "[]", "{}", '{"type": 1}'])
def test_anything_else_is_a_protocol_error(raw: str | bytes) -> None:
    with pytest.raises(ProtocolError):
        decode(raw)


@pytest.mark.parametrize(
    "robot_id",
    [
        "a.b",  # NATS would read two tokens
        "*",  # and these two would match other robots
        ">",
        "r1/sensor",  # looks like one of our topics
        "r1\n",
        "",
        "r" * 65,
        None,
    ],
)
def test_ids_that_would_corrupt_a_topic_are_refused(robot_id: object) -> None:
    assert not is_robot_id(robot_id)


def test_ordinary_ids_are_accepted() -> None:
    assert is_robot_id("Lab-3_r1")


# Knowing when it is safe to publish


def routez(**wanted: list[str] | None) -> dict[str, Any]:
    """A /routez report, with each peer named like player_s1."""
    routes = [
        {"remote_name": name.replace("_", "-"), "subscriptions_list": subjects}
        for name, subjects in wanted.items()
    ]
    return {"routes": routes}


SENSOR, STATUS = "robot/r1/sensor", "robot/r1/status"
PLAYER = [f"robot/r1/{topic}" for topic in TOPICS["player"]]
USER = [f"robot/r1/{topic}" for topic in TOPICS["user"]]


@pytest.mark.parametrize(
    "report, absent",
    [
        (routez(player_s1=PLAYER, user_s1=[*USER, "other"]), []),
        (routez(player_s1=PLAYER), ["user-s1"]),
        (
            routez(player_s1=PLAYER, user_s1=["robot/r1/processed", STATUS]),
            ["user-s1 on robot/r1/sensor"],
        ),
        (  # linked, but nobody has subscribed yet
            routez(player_s1=None, user_s1=None),
            [f"player-s1 on {s}" for s in PLAYER] + [f"user-s1 on {s}" for s in USER],
        ),
        (  # another session's user, and another robot's topics
            routez(
                player_s1=["robot/r2/sensor", "robot/r1/command", STATUS], user_s0=USER
            ),
            ["player-s1 on robot/r1/sensor", "user-s1"],
        ),
        ({"routes": None}, ["player-s1", "user-s1"]),
        ({}, ["player-s1", "user-s1"]),  # the monitor did not answer
    ],
)
def test_robot_waits_for_everyone_who_receives_its_messages(
    report: dict[str, Any], absent: list[str]
) -> None:
    assert missing("robot", "s1", "r1", report) == absent


def test_subjects_spread_over_several_sockets_count_together() -> None:
    routes = [
        {"remote_name": "player-s1", "subscriptions_list": [SENSOR]},
        {"remote_name": "player-s1"},
        {"remote_name": "player-s1", "subscriptions_list": [STATUS]},
    ]
    assert peer_subscriptions({"routes": routes}) == {"player-s1": {SENSOR, STATUS}}


# What Player makes of a reading


@pytest.mark.parametrize(
    "data, result",
    [
        (b'{"state": 25.5}', {"state": 25.5, "status": "normal"}),
        (b'{"state": 29.9}', {"state": 29.9, "status": "normal"}),
        (b'{"state": 30}', {"state": 30, "status": "high"}),  # the threshold itself
        (b'{"state": "25.5"}', None),
        (b'{"state": true}', None),
        (b'{"state": NaN}', None),  # Python's JSON parser accepts this
        (b"{}", None),
        (b"[]", None),
        (b"{", None),
    ],
)
def test_player_classifies_numbers_and_skips_the_rest(
    data: bytes, result: dict[str, object] | None
) -> None:
    assert process(data, threshold=30) == result


# What Robot makes of a command


@pytest.mark.parametrize(
    "data, decision",
    [
        (b'{"command": "stop"}', Execute("stop", {"command": "stop"})),
        (
            b'{"command": "forward", "id": "42"}',
            Execute("forward", {"command": "forward", "id": "42"}),
        ),
        (
            b'{"command": "fly", "id": 7}',
            Reject({"command": "fly", "id": 7, "reason": "unsupported command"}),
        ),
        (b"{}", Reject({"command": None, "reason": "unsupported command"})),
        (b'"stop"', Reject({"reason": "not a JSON object"})),
        (b"stop", Reject({"reason": "not JSON"})),
        (b"\xff", Reject({"reason": "not JSON"})),
    ],
)
def test_robot_obeys_only_commands_it_knows(
    data: bytes, decision: Execute | Reject
) -> None:
    assert decide_command(data, may_move=True) == decision


def test_only_stop_is_obeyed_while_the_robot_may_not_move() -> None:
    stop = Execute("stop", {"command": "stop"})
    assert decide_command(b'{"command": "stop"}', may_move=False) == stop
    reason = "the session is not active"
    refusal = Reject({"command": "forward", "id": "42", "reason": reason})
    forward = b'{"command": "forward", "id": "42"}'
    assert decide_command(forward, may_move=False) == refusal


# What the cloud allows


@pytest.mark.parametrize(
    "robot_id, problem",
    [
        ("r2", None),
        ("r1", "robot r1 is already registered"),
        ("a.b", "robot_id must be 1 to 64 letters, digits, '_' or '-'"),
        (None, "robot_id must be 1 to 64 letters, digits, '_' or '-'"),
    ],
)
def test_only_new_robots_with_a_valid_id_can_register(
    robot_id: str | None, problem: str | None
) -> None:
    assert why_not_register(robot_id, {"r1"}) == problem


@pytest.mark.parametrize(
    "robot_id, busy_robot, problem",
    [
        ("r1", None, None),
        ("r9", None, "no robot called r9 is connected"),
        (None, None, "no robot called None is connected"),
        (["r1"], None, "no robot called ['r1'] is connected"),
        ("r1", "r1", "busy with a session on r1, try again later"),
        ("r2", "r1", "busy with a session on r1, try again later"),
    ],
)
def test_only_a_known_robot_can_be_selected_and_only_when_idle(
    robot_id: object, busy_robot: str | None, problem: str | None
) -> None:
    assert why_not_connect(robot_id, {"r1", "r2"}, busy_robot) == problem


@pytest.mark.parametrize("busy_robot", [None, "r2"])
def test_list_calls_a_robot_available_exactly_when_it_can_be_selected(
    busy_robot: str | None,
) -> None:
    robots = {"r3", "r1", "r2"}
    statuses = robot_statuses(robots, busy_robot)
    assert list(statuses) == ["r1", "r2", "r3"]
    for robot_id, status in statuses.items():
        selectable = why_not_connect(robot_id, robots, busy_robot) is None
        assert (status == "available") is selectable
        assert (status == "busy") is (robot_id == busy_robot)


def test_reports_from_another_session_are_ignored() -> None:
    session = Session("r1", members={})
    for kind in "ready", "stopped", "failed":
        session.record("robot", {"type": kind, "session": "an older one"})
        session.record("robot", {"type": kind})
    assert not session.ready["robot"].is_set()
    assert not session.stopped["robot"].is_set()
    assert not session.ended.is_set()


def test_the_first_reason_to_end_a_session_wins() -> None:
    session = Session("r1", members={})
    session.record("robot", {"type": "failed", "session": session.id, "reason": "no port"})
    session.lost("user")
    assert session.end_reason == "robot failed, no port"


def test_a_robot_that_may_still_be_moving_is_mentioned_even_when_already_ending() -> None:
    session = Session("r1", members={})
    session.end("user disconnected")
    report = {"type": "failed", "session": session.id, "reason": "motor bus down"}
    session.record("robot", report)
    session.lost("robot")  # without ever confirming that it stopped
    assert session.end_reason == (
        "user disconnected; robot failed, motor bus down; robot connection lost"
    )

    session = Session("r1", members={})
    session.end("user disconnected")
    session.record("robot", {"type": "stopped", "session": session.id})
    session.lost("robot")
    assert session.end_reason == "user disconnected"


def test_simulated_readings_repeat_in_order() -> None:
    jetbot = FakeJetBot()
    readings = [jetbot.read_sensor() for _ in range(2 * len(READINGS))]
    assert readings == READINGS + READINGS


# What the operator types and sees


@pytest.mark.parametrize(
    "line, action",
    [
        ("list\n", Ask(encode("list"))),
        ("  connect   r1 \n", Ask(encode("connect", robot_id="r1"))),
        ("disconnect\n", Ask(encode("disconnect"))),
        ("forward\n", Drive({"command": "forward"})),
        ("stop\n", Drive({"command": "stop"})),
        ("quit\n", Quit()),
        ("", Quit()),  # Ctrl+D
        ("\n", Say("")),
    ],
)
def test_typed_lines_become_actions(line: str, action: Ask | Drive | Quit | Say) -> None:
    assert parse(line) == action


@pytest.mark.parametrize("line", ["connect\n", "connect r1 r2\n", "STOP\n", "fly\n"])
def test_a_mistyped_line_does_nothing_but_help(line: str) -> None:
    assert parse(line) == Say(f"Unknown command. {HELP}")


@pytest.mark.parametrize(
    "message, text",
    [
        (encode("robots", robots={"r1": "available", "r2": "busy"}), "r1 available\nr2 busy"),
        (encode("robots", robots={}), "No robots connected."),
        (encode("disconnected", reason="robot connection lost"), "robot connection lost"),
        (encode("error", message="no robot called r9"), "no robot called r9"),
        (encode("surprise"), "surprise"),  # shown, never swallowed
    ],
)
def test_the_operator_is_told_what_happened(message: str, text: str) -> None:
    assert text in describe(decode(message))


# What the benchmark reports


@pytest.mark.parametrize(
    "times, percent, expected",
    [
        ([float(n) for n in range(100, 0, -1)], 50, 50),  # sorted first
        ([float(n) for n in range(1, 101)], 95, 95),
        ([float(n) for n in range(1, 101)], 100, 100),
        ([1, 2, 3], 50, 2),
        ([7], 95, 7),
    ],
)
def test_percentile_is_a_time_that_was_really_measured(
    times: list[float], percent: int, expected: float
) -> None:
    assert percentile(times, percent) == expected


def test_report_counts_timeouts_and_survives_having_no_times() -> None:
    lines = report([1.0, 3.0], timeouts=2).splitlines()
    assert "attempts   4" in lines and "timeouts   2" in lines
    assert "ms" not in report([], timeouts=5)


def test_a_late_answer_does_not_count_for_the_next_command() -> None:
    timer = Timer("user", cast(Any, None))
    timer.waiting_for = "bench-8"

    def hear(event: str, command_id: str) -> bool:
        status = encode("status", event=event, id=command_id).encode()
        asyncio.run(timer.receive(cast(Any, None), "status", status))
        return timer.arrived.is_set()

    assert not hear("executed", "bench-7")
    assert not hear("rejected", "bench-8")
    assert hear("executed", "bench-8")
