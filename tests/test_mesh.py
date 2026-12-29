"""Three real NATS servers, linked in a triangle."""

import asyncio
import json
from collections import defaultdict
from typing import Any

import cloud_service.player
from common import mesh
from common.channel import Channel, Receive, open_channel

READINGS = [{"state": number} for number in range(200)]
PROCESSED = [
    {"state": number, "status": "normal" if number < 30 else "high"}
    for number in range(200)
]
COMMAND = {"command": "stop"}


def test_every_subscriber_gets_every_message_in_order(nats_ports: None) -> None:
    received: dict[str, list[Any]] = defaultdict(list)  # by role and topic

    def record_as(role: str) -> Receive:
        async def receive(channel: Channel, topic: str, data: bytes) -> None:
            received[f"{role} {topic}"].append(json.loads(data))
            if role == "player":
                await cloud_service.player.receive(channel, topic, data)

        return receive

    async def publish_readings(robot: Channel) -> None:
        await robot.wait_for_peers()
        for reading in READINGS:
            await robot.publish("sensor", reading)

    async def scenario() -> None:
        address = mesh.player_address(0)
        async with (
            open_channel("player", "s1", "r1", 0, record_as("player")),
            open_channel("robot", "s1", "r1", 0, record_as("robot"), address) as robot,
        ):
            # Robot is ready before User has even started. If it didn't wait for User,
            # User would miss the first readings.
            publishing = asyncio.create_task(publish_readings(robot))
            async with open_channel(
                "user", "s1", "r1", 0, record_as("user"), address
            ) as user:
                await publishing
                await user.wait_for_peers()
                await user.publish("command", COMMAND)
                await user.publish_status("joined")

                async with asyncio.timeout(5):
                    while (
                        len(received["user processed"]) < len(READINGS)
                        or not received["robot command"]
                        or not received["robot status"]
                    ):
                        await asyncio.sleep(0.01)
                await asyncio.sleep(0.1)  # long enough for a duplicate to show up

    asyncio.run(scenario())
    joined = [{"source": "user", "event": "joined"}]
    assert received == {
        "player sensor": READINGS,
        "player command": [COMMAND],
        "player status": joined,
        "robot command": [COMMAND],
        "robot status": joined,
        "user sensor": READINGS,
        "user processed": PROCESSED,
        "user status": joined,
    }
