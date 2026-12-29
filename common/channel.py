"""One program's NATS server, and a client to publish and subscribe with."""

import asyncio
import json
import logging
from asyncio.subprocess import Process
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any

import nats
from nats.aio.client import Client
from nats.aio.msg import Msg

from common import mesh
from common.runtime import run_together


@dataclass
class Channel:
    role: str
    session: str
    robot_id: str
    ports: mesh.Ports
    server: Process
    client: Client
    open: bool = True  # messages are ignored once this is False
    error: Exception | None = None
    failed: asyncio.Event = field(default_factory=asyncio.Event)

    async def wait_for_peers(self) -> None:
        await mesh.wait_for_peers(
            self.role, self.session, self.robot_id, self.ports.monitor
        )

    async def watch(self) -> None:
        """Run until a server, a link or a message handler fails, then raise why."""
        await run_together(
            mesh.watch_links(
                self.server,
                self.role,
                self.session,
                self.robot_id,
                self.ports.monitor,
            ),
            self.wait_for_error(),
        )

    async def wait_for_error(self) -> None:
        await self.failed.wait()
        if self.error:
            raise self.error

    async def publish(self, topic: str, payload: dict[str, Any]) -> None:
        # Assumption: a message only reaches whoever is connected when it is sent.
        # Nothing is stored or sent again, because an old `forward` could be dangerous.
        subject = f"robot/{self.robot_id}/{topic}"
        await self.client.publish(subject, json.dumps(payload).encode())

    async def publish_status(self, event: str, **details: Any) -> None:
        # A status says who sent it and what happened: joined, executed, rejected or
        # failed. This tells the user what became of each command.
        await self.publish("status", {"source": self.role, "event": event, **details})


Receive = Callable[[Channel, str, bytes], Awaitable[None]]


@asynccontextmanager
async def open_channel(
    role: str,
    session: str,
    robot_id: str,
    slot: int,
    receive: Receive,
    player_address: str | None = None,
) -> AsyncGenerator[Channel]:
    """Start this program's NATS server and subscribe to its topics.

    Use it with `async with`, which also stops the server at the end.
    """
    log = logging.getLogger(role)
    ports = mesh.ports_for(role, slot)
    channel: Channel | None = None

    async def on_error(error: Exception) -> None:
        # NATS calls this when `receive` fails, and when it had to drop a message.
        # Ignore all further messages, and let `watch` pass the error on.
        log.warning("NATS error: %s", error)
        if channel and channel.open:
            channel.open = False
            channel.error = error
            channel.failed.set()

    async def on_message(message: Msg) -> None:
        log.info("%s %s", message.subject, message.data.decode(errors="replace"))
        if channel and channel.open:
            await receive(channel, message.subject.rsplit("/", 1)[1], message.data)

    async with mesh.nats_server(
        role, session, robot_id, ports, player_address
    ) as server:
        url = f"nats://{mesh.HOST}:{ports.client}"
        client = await nats.connect(url, allow_reconnect=False, error_cb=on_error)
        channel = Channel(role, session, robot_id, ports, server, client)
        try:
            for topic in mesh.TOPICS[role]:
                subject = f"robot/{robot_id}/{topic}"
                await client.subscribe(subject, cb=on_message)
            await client.flush()  # our server has the subscriptions once this returns
            yield channel
        finally:
            channel.open = False
            await client.close()
