"""One role's place in the mesh. Its own NATS server, and a client to use it."""

import json
import logging
from asyncio.subprocess import Process
from collections.abc import AsyncGenerator, Awaitable, Callable, Coroutine
from contextlib import asynccontextmanager
from typing import Any

import nats
import nats.errors
from nats.aio.client import Client
from nats.aio.msg import Msg

from common import mesh
from common.tasks import until_first
from common.topics import received_by, subject

FAILURES = (OSError, mesh.ServerError, nats.errors.Error)


class Channel:
    def __init__(
        self, role: str, session: str, robot_id: str, server: Process, client: Client
    ) -> None:
        self.role = role
        self.open = True  # once False, messages still in the queue are dropped
        self._server = server
        self._session = session
        self._robot_id = robot_id
        self._client = client

    async def wait_for_peers(self) -> None:
        await until_first(
            mesh.until_exit(self._server, self.role, self._session),
            mesh.wait_for_peers(self.role, self._session, self._robot_id),
        )

    async def while_healthy(self, work: Coroutine[Any, Any, object]) -> None:
        """Run work, but raise as soon as the triangle is no longer whole."""
        await until_first(
            mesh.until_exit(self._server, self.role, self._session),
            mesh.until_unlinked(self.role, self._session, self._robot_id),
            work,
        )

    async def publish(self, topic: str, payload: dict[str, Any]) -> None:
        data = json.dumps(payload).encode()
        await self._client.publish(subject(self._robot_id, topic), data)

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
        log.warning("NATS problem, %r", error)

    async with mesh.nats_server(role, session, seed) as server:
        client = await nats.connect(
            mesh.client_url(role), allow_reconnect=False, error_cb=on_error
        )
        channel = Channel(role, session, robot_id, server, client)

        async def on_message(message: Msg) -> None:
            log.info("%s %s", message.subject, message.data.decode(errors="replace"))
            if channel.open:
                await receive(channel, message.subject.rsplit("/", 1)[1], message.data)

        try:
            for topic in received_by(role):
                await client.subscribe(subject(robot_id, topic), cb=on_message)
            await client.flush()  # returns once our server has the subscriptions
            yield channel
        finally:
            channel.open = False
            await client.close()
