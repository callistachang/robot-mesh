"""One role's own NATS server, and a client to publish and subscribe with."""

import asyncio
import json
import logging
from asyncio.subprocess import Process
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any

import nats
import nats.errors
from nats.aio.client import Client
from nats.aio.msg import Msg
from nats.aio.subscription import Subscription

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
    subscriptions: list[Subscription] = field(default_factory=list)

    async def wait_for_peers(self) -> None:
        await mesh.wait_for_peers(self.role, self.session, self.robot_id)

    async def watch(self) -> None:
        await mesh.watch(self.server, self.role, self.session, self.robot_id)

    async def catch_up(self) -> None:
        """Wait until every message that has reached us so far was acted on."""
        await self.client.flush()  # what our server had for us is now in these queues
        while any(subscription.pending_msgs for subscription in self.subscriptions):
            await asyncio.sleep(0)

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
    role: str,
    session: str,
    robot_id: str,
    receive: Receive,
    on_failure: Callable[[Exception], None],
    seed: str | None = None,
) -> AsyncGenerator[Channel]:
    """Start this role's server and subscribe to its topics.

    Call `wait_for_peers` before publishing, or early messages may be lost.

    NATS runs `receive` in its own task and only logs what it raises. So the first
    failure closes the channel to messages and goes to `on_failure`, which should end
    the session.
    """
    log = logging.getLogger(role)

    async def on_error(error: Exception) -> None:
        log.warning("NATS client reported %r", error)

    async def on_message(message: Msg) -> None:
        log.info("%s %s", message.subject, message.data.decode(errors="replace"))
        if channel.open:
            topic = message.subject.split("/")[-1]
            try:
                await receive(channel, topic, message.data)
            except Exception as error:
                if channel.open:  # or else the session is already ending
                    channel.open = False
                    log.exception("could not handle a message on %s", topic)
                    on_failure(error)

    async with mesh.nats_server(role, session, seed) as server:
        url = f"nats://{mesh.HOST}:{mesh.PORTS[role].client}"
        client = await nats.connect(url, allow_reconnect=False, error_cb=on_error)
        channel = Channel(role, session, robot_id, server, client)
        try:
            for topic in mesh.TOPICS[role]:
                subject = f"robot/{robot_id}/{topic}"
                channel.subscriptions.append(
                    await client.subscribe(subject, cb=on_message)
                )
            await client.flush()  # returns once our server has the subscriptions
            channel.open = True
            yield channel
        finally:
            channel.open = False
            await client.close()
