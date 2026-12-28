"""Robot's and User's part in a session, on instructions from the cloud."""

import asyncio
import logging
from contextlib import suppress
from dataclasses import dataclass, field
from typing import Any

from websockets.asyncio.client import ClientConnection
from websockets.exceptions import ConnectionClosed

from common.channel import Channel, open_channel
from common.protocol import encode


@dataclass
class Member:
    """Keeps a channel open while the cloud wants it open.

    Robot overrides `receive`, `work` and `finish` to add its own behaviour.
    """

    role: str
    ws: ClientConnection
    channel: Channel | None = field(default=None, init=False)  # set once linked
    active: asyncio.Event = field(default_factory=asyncio.Event, init=False)
    task: asyncio.Task[None] | None = field(default=None, init=False)

    async def receive(self, channel: Channel, topic: str, data: bytes) -> None:
        """React to a message. It has already been logged."""

    async def work(self, channel: Channel) -> None:
        """Runs while the session is active. If it fails, the session ends."""
        await asyncio.Event().wait()  # nothing to do but stay

    def finish(self) -> None:
        """Runs when the session ends. No message reaches `receive` after this."""

    async def start(self, message: dict[str, Any]) -> None:
        await self.leave()
        self.active.clear()
        # In the background, because the caller has to go on reading messages.
        self.task = asyncio.create_task(
            self._take_part(message["session"], message["robot_id"], message["seed"])
        )

    def activate(self) -> None:
        """Everyone is ready, so publishing may begin."""
        self.active.set()

    async def stop(self, message: dict[str, Any]) -> None:
        await self.leave()
        await self.ws.send(encode("stopped", session=message["session"]))

    async def leave(self) -> None:
        """Stop our server and wait until it is gone. Safe to call at any time."""
        if self.task:
            self.task.cancel()
            await asyncio.wait({self.task})
            self.task = None

    async def _take_part(self, session: str, robot_id: str, seed: str) -> None:
        log = logging.getLogger(self.role)
        try:
            async with open_channel(
                self.role, session, robot_id, self.receive, seed
            ) as channel:
                try:
                    await channel.wait_for_peers()
                    log.info("linked to both peers")
                    self.channel = channel
                    await self.ws.send(encode("ready", session=session))
                    await self.active.wait()
                    await channel.announce("joined")
                    async with asyncio.TaskGroup() as group:  # one fails, both stop
                        group.create_task(channel.watch())
                        group.create_task(self.work(channel))
                finally:
                    # Before the server shuts down, because that can take a while.
                    channel.open = False
                    self.channel = None
                    self.finish()
        except ConnectionClosed:
            pass  # the cloud is gone, and whoever reads from it will notice too
        except Exception as error:
            if isinstance(error, ExceptionGroup):  # how TaskGroup reports a failure
                error = error.exceptions[0]
            log.warning("session failed, %r", error)
            with suppress(ConnectionClosed):
                reason = str(error)
                await self.ws.send(encode("failed", session=session, reason=reason))
