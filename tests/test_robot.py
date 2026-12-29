"""What the robot does with commands, its sensor and a broken motor."""

import asyncio

import pytest

from robot.simulator import FakeJetBot
from tests.participants import connected


def test_commands_move_the_motors_and_are_confirmed(nats_ports: None) -> None:
    async def scenario() -> None:
        jetbot = FakeJetBot()
        async with connected(jetbot) as user:
            done = {"source": "robot", "event": "executed", "command": "forward"}
            assert await user.command(command="forward") == done
            assert (jetbot.left_motor.value, jetbot.right_motor.value) == (1, 1)

            status = await user.command(command="fly", id="7")
            assert (status["event"], status["id"]) == ("rejected", "7")
            assert jetbot.left_motor.value == 1  # still doing as last told

            assert user.channel
            for invalid in (b"invalid", b"[]", b'{"command": 1}'):
                await user.channel.client.publish("robot/r1/command", invalid)
                assert (await user.next_status())["event"] == "rejected"
                assert jetbot.left_motor.value == 1
            status = await user.command(command="stop", id="8")
            assert (status["event"], status["id"]) == ("executed", "8")
            assert (jetbot.left_motor.value, jetbot.right_motor.value) == (0, 0)

    asyncio.run(scenario())


class StuckMotor(FakeJetBot):
    def forward(self, speed: float = 1.0) -> None:
        self.left_motor.value = speed
        raise RuntimeError("right motor stuck")


def test_a_failing_motor_is_reported_and_stops_the_robot(nats_ports: None) -> None:
    async def scenario() -> None:
        jetbot = StuckMotor()
        async with connected(jetbot) as user:
            status = await user.command(command="forward", id="1")
            assert (status["event"], status["id"]) == ("failed", "1")
            assert (await user.answer())["reason"] == "robot failed, right motor stuck"
            assert jetbot.left_motor.value == 0

    asyncio.run(scenario())


def test_the_sensor_is_published_every_second(nats_ports: None) -> None:
    async def scenario() -> None:
        async with connected(FakeJetBot()) as user, asyncio.timeout(5):
            readings = [await user.sensors.get() for _ in range(3)]
            assert [data for _, data in readings] == [
                {"state": 25.5},
                {"state": 27.0},
                {"state": 28.5},
            ]
            for (first, _), (second, _) in zip(readings, readings[1:]):
                assert second - first == pytest.approx(1.0, abs=0.3)

    asyncio.run(scenario())
