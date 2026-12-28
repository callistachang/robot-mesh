"""The functional core. Every decision, tested with plain values only.

The other test files cover the shell, with real sockets and processes.
"""

import json

import pytest

import user.core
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
from common.protocol import ProtocolError, decode, encode, is_robot_id
from common.topology import linked_peers, peers_of, server_name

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


def routez(*remote_names: str) -> bytes:
    return json.dumps({"routes": [{"remote_name": n} for n in remote_names]}).encode()


@pytest.mark.parametrize(
    "report, linked",
    [
        (routez("player-s1", "user-s1"), True),
        (routez("player-s1", "player-s1", "player-s1"), False),  # sockets, not peers
        (routez("player-s1", "user-s0"), False),  # left over from another session
        (b'{"routes": null}', False),
        (b"", False),  # the monitor did not answer
    ],
)
def test_robot_is_linked_only_when_both_peers_of_this_session_are(
    report: bytes, linked: bool
) -> None:
    assert (peers_of("robot", "s1") <= linked_peers(report)) is linked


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
    "line, request_",
    [
        ("list\n", encode("list")),
        ("  connect   r1 \n", encode("connect", robot_id="r1")),
        ("disconnect\n", encode("disconnect")),
        ("connect\n", None),  # which robot?
        ("connect r1 r2\n", None),
        ("LIST\n", None),
        ("\n", None),
    ],
)
def test_typed_lines_become_requests(line: str, request_: str | None) -> None:
    assert user.core.to_request(line) == request_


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
    assert text in user.core.describe(decode(message))
