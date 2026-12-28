"""One role's own NATS server, and a client to publish and subscribe with."""

import json
import logging
from asyncio.subprocess import Process
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

import nats
import nats.errors
from nats.aio.client import Client
from nats.aio.msg import Msg

from common import mesh

FAILURES = (OSError, mesh.ServerError, nats.errors.Error)


@dataclass
class Channel:
    role: str
    session: str
    robot_id: str
    server: Process
    client: Client
    open: bool = False  # messages are only acted on while this is True

    async def wait_for_peers(self) -> None:
        await mesh.wait_for_peers(self.role, self.session, self.robot_id)

    async def watch(self) -> None:
        await mesh.watch(self.server, self.role, self.session, self.robot_id)

    async def publish(self, topic: str, payload: dict[str, Any]) -> None:
        """Send to everyone connected now. Nothing is stored or sent again."""
        subject = f"robot/{self.robot_id}/{topic}"
        await self.client.publish(subject, json.dumps(payload).encode())

    async def announce(self, event: str, **details: Any) -> None:
        """Tell everyone what this role just did."""
        await self.publish("status", {"source": self.role, "event": event, **details})


Receive = Callable[[Channel, str, bytes], Awaitable[None]]


@asynccontextmanager
async def open_channel(
    role: str, session: str, robot_id: str, receive: Receive, seed: str | None = None
) -> AsyncGenerator[Channel]:
    """Start this role's server and subscribe to its topics.

    Call `wait_for_peers` before publishing, or early messages may be lost.
    """
    log = logging.getLogger(role)

    async def on_error(error: Exception) -> None:
        log.warning("NATS client reported %r", error)

    async def on_message(message: Msg) -> None:
        log.info("%s %s", message.subject, message.data.decode(errors="replace"))
        if channel.open:
            topic = message.subject.split("/")[-1]
            await receive(channel, topic, message.data)

    async with mesh.nats_server(role, session, seed) as server:
        url = f"nats://{mesh.HOST}:{mesh.PORTS[role].client}"
        client = await nats.connect(url, allow_reconnect=False, error_cb=on_error)
        channel = Channel(role, session, robot_id, server, client)
        try:
            for topic in mesh.TOPICS[role]:
                await client.subscribe(f"robot/{robot_id}/{topic}", cb=on_message)
            await client.flush()  # returns once our server has the subscriptions
            channel.open = True
            yield channel
        finally:
            channel.open = False
            await client.close()
