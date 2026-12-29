"""Command delivery, sensor timing and simulated hardware failures."""

import asyncio
from contextlib import AsyncExitStack

import pytest

import robot.main as robot
from robot.simulator import FakeJetBot
from tests.participants import (
    connected,
    operator,
    running_cloud,
    running_robot,
    wait_until_stopped,
)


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


@pytest.mark.parametrize("ending", ["disconnect", "user vanishes", "cloud vanishes"])
def test_session_loss_stops_both_motors(ending: str, nats_ports: None) -> None:
    async def scenario() -> None:
        bot = FakeJetBot()
        async with AsyncExitStack() as stack:
            url = await stack.enter_async_context(running_cloud())
            async with running_robot(url, jetbot=bot), operator(url) as user:
                await user.ask("connect", robot_id="r1")
                await user.command(command="forward")
                if ending == "disconnect":
                    await user.ask("disconnect")
                elif ending == "user vanishes":
                    user.ws.transport.abort()
                else:
                    await stack.aclose()
                await wait_until_stopped(bot)

    asyncio.run(scenario())


class BrokenSensor(FakeJetBot):
    def read_sensor(self) -> float:
        if self.readings_taken == 2:
            raise RuntimeError("sensor unplugged")
        return super().read_sensor()


def test_a_failing_sensor_stops_the_robot_and_ends_the_session(
    nats_ports: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(robot, "SENSOR_INTERVAL", 0.2)

    async def scenario() -> None:
        async with running_cloud() as url, operator(url) as user:
            async with running_robot(url, jetbot=BrokenSensor()) as jetbot:
                await user.ask("connect", robot_id="r1")
                await user.command(command="forward")
                answer = await user.answer()
                assert answer["reason"] == "robot failed, sensor unplugged"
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


class DeadBrakes(FakeJetBot):
    def stop(self) -> None:
        raise RuntimeError("motor bus down")


def test_motors_that_will_not_stop_do_not_block_cleanup(nats_ports: None) -> None:
    async def scenario() -> None:
        async with connected(DeadBrakes()) as user:
            assert (await user.command(command="stop"))["event"] == "failed"
            assert (await user.answer())["reason"] == "robot failed, motor bus down"
            assert (await user.ask("connect", robot_id="r1"))["type"] == "active"

    asyncio.run(scenario())


def test_default_sensor_stream(nats_ports: None) -> None:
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
