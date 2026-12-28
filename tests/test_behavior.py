"""Decisions that need no network."""

import pytest

from cloud_service.core import Admit, Refuse, Reply, decide, is_heartbeat
from common.protocol import ProtocolError, decode, encode, is_robot_id


def test_messages_survive_the_wire() -> None:
    assert decode(encode("register", robot_id="r1")) == {
        "type": "register",
        "robot_id": "r1",
    }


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
    assert decide(encode("register", robot_id=robot_id), {"r1"}) == decision


def test_cloud_lists_robots_in_a_stable_order() -> None:
    reply = Reply(encode("robots", robots=["r1", "r2", "r3"]))
    assert decide(encode("list"), {"r3", "r1", "r2"}) == reply


@pytest.mark.parametrize("raw", ["{", encode("dance")])
def test_cloud_explains_a_bad_message_and_keeps_listening(raw: str) -> None:
    decision = decide(raw, set())
    assert isinstance(decision, Reply)
    assert decode(decision.message)["type"] == "error"


def test_only_a_heartbeat_counts_as_one() -> None:
    assert is_heartbeat(encode("heartbeat"))
    assert not is_heartbeat(encode("list"))
    assert not is_heartbeat("{")
