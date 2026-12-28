"""The functional core. Every decision, tested with plain values only.

The other test files cover the shell, with real sockets and processes.
"""

import json

import pytest

from cloud_service.core import (
    Admit,
    Close,
    Failed,
    Heartbeat,
    Ignore,
    Open,
    Progress,
    Ready,
    Refuse,
    Reply,
    Stopped,
    View,
    decide,
    decide_robot,
)
from cloud_service.player import process
from common.protocol import ProtocolError, decode, encode, is_robot_id
from common.topics import missing
from common.topology import peer_subscriptions, server_name
from robot.core import Execute, Reject
from robot.core import decide as decide_command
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


# Recognising servers


@pytest.mark.parametrize(
    "greeting, name",
    [
        (b'INFO {"server_id":"NA","server_name":"robot-1f"} \r\n', "robot-1f"),
        (b"", None),  # nobody listening, or closed without a word
        (b"+OK 42\r\n", None),  # another protocol, even if the rest is valid JSON
        (b'INFO {"server_id":"NA","server_na', None),  # died mid-line
    ],
)
def test_only_a_complete_nats_greeting_identifies_a_server(
    greeting: bytes, name: str | None
) -> None:
    assert server_name(greeting) == name


# Knowing when it is safe to publish


def routez(**wanted: list[str] | None) -> bytes:
    """A /routez report, with each peer named like player_s1."""
    routes = [
        {"remote_name": name.replace("_", "-"), "subscriptions_list": subjects}
        for name, subjects in wanted.items()
    ]
    return json.dumps({"routes": routes}).encode()


SENSOR, STATUS = "robot/r1/sensor", "robot/r1/status"


@pytest.mark.parametrize(
    "report, absent",
    [
        (routez(player_s1=[SENSOR, STATUS], user_s1=[STATUS, SENSOR, "other"]), []),
        (routez(player_s1=[SENSOR, STATUS]), ["user-s1"]),
        (
            routez(player_s1=[SENSOR, STATUS], user_s1=[STATUS]),
            ["user-s1 on robot/r1/sensor"],
        ),
        (  # linked, but nobody has subscribed yet
            routez(player_s1=None, user_s1=None),
            [f"{peer} on {s}" for peer in ("player-s1", "user-s1") for s in (SENSOR, STATUS)],
        ),
        (  # another session's user, and another robot's topics
            routez(player_s1=["robot/r2/sensor", STATUS], user_s0=[SENSOR, STATUS]),
            ["player-s1 on robot/r1/sensor", "user-s1"],
        ),
        (b'{"routes": null}', ["player-s1", "user-s1"]),
        (b"", ["player-s1", "user-s1"]),  # the monitor did not answer
    ],
)
def test_robot_waits_for_everyone_who_receives_its_messages(
    report: bytes, absent: list[str]
) -> None:
    assert missing("robot", "s1", "r1", report) == absent


def test_subjects_spread_over_several_sockets_count_together() -> None:
    routes = [
        {"remote_name": "player-s1", "subscriptions_list": [SENSOR]},
        {"remote_name": "player-s1"},
        {"remote_name": "player-s1", "subscriptions_list": [STATUS]},
    ]
    report = json.dumps({"routes": routes}).encode()
    assert peer_subscriptions(report) == {"player-s1": {SENSOR, STATUS}}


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
    assert decide_command(data) == decision


# What the cloud decides


@pytest.mark.parametrize(
    "robot_id, decision",
    [
        ("r2", Admit("r2")),
        ("r1", Refuse("robot r1 is already registered")),
        ("a.b", Refuse("robot_id must be 1 to 64 letters, digits, '_' or '-'")),
        (None, Refuse("robot_id must be 1 to 64 letters, digits, '_' or '-'")),
    ],
)
def test_cloud_admits_only_new_valid_robots(
    robot_id: str | None, decision: Admit | Refuse
) -> None:
    view = View(robots={"r1"})
    assert decide(encode("register", robot_id=robot_id), view) == decision


def test_list_shows_every_robot_in_order_and_which_is_busy() -> None:
    view = View(robots={"r3", "r1", "r2"}, busy_robot="r2")
    decision = decide(encode("list"), view)
    assert isinstance(decision, Reply)
    robots = decode(decision.message)["robots"]
    assert list(robots.items()) == [
        ("r1", "available"),
        ("r2", "busy"),
        ("r3", "available"),
    ]


IDLE = View(robots={"r1", "r2"})
BUSY = View(robots={"r1", "r2"}, busy_robot="r1")
MINE = View(robots={"r1", "r2"}, busy_robot="r1", own_session="s1")


def test_a_free_robot_can_be_selected() -> None:
    assert decide(encode("connect", robot_id="r1"), IDLE) == Open("r1")


@pytest.mark.parametrize(
    "request_, view, complaint",
    [
        (encode("connect", robot_id="r9"), IDLE, "no robot called r9"),
        (encode("connect"), IDLE, "no robot called None"),
        (encode("connect", robot_id=["r1"]), IDLE, "no robot called"),
        (encode("connect", robot_id="r1"), BUSY, "busy with a session on r1"),
        (encode("connect", robot_id="r2"), BUSY, "busy with a session on r1"),
        (encode("connect", robot_id="r2"), MINE, "busy with a session on r1"),
        (encode("disconnect"), BUSY, "not connected"),  # someone else's session
        (encode("dance"), IDLE, "unknown message type 'dance'"),
        ("{", IDLE, "not JSON"),
    ],
)
def test_impossible_requests_are_explained(
    request_: str, view: View, complaint: str
) -> None:
    decision = decide(request_, view)
    assert isinstance(decision, Reply)
    message = decode(decision.message)
    assert message["type"] == "error" and complaint in message["message"]


def test_only_the_sessions_own_user_can_end_it() -> None:
    assert decide(encode("disconnect"), MINE) == Close()


@pytest.mark.parametrize(
    "message, progress",
    [
        (encode("ready", session="s1"), Ready()),
        (encode("failed", session="s1", reason="no port"), Failed("no port")),
        (encode("stopped", session="s1"), Stopped()),
        (encode("failed", session="s0", reason="late"), Ignore()),
        (encode("ready"), Ignore()),
    ],
)
def test_progress_counts_only_for_the_senders_own_session(
    message: str, progress: Progress | Ignore
) -> None:
    assert decide(message, MINE) == decide_robot(message, "s1") == progress
    assert decide(message, BUSY) == decide_robot(message, None) == Ignore()


def test_only_a_heartbeat_counts_as_one() -> None:
    assert decide_robot(encode("heartbeat"), None) == Heartbeat()
    assert decide_robot(encode("list"), None) == Ignore()
    assert decide_robot("{", None) == Ignore()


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
