"""Robot's and User's part in a session, on instructions from the cloud."""

import asyncio
import logging
from contextlib import suppress
from typing import Any

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed

from common.channel import FAILURES, Channel, open_channel
from common.protocol import KEEPALIVE, encode


def connect_to_cloud(url: str) -> connect:
    return connect(
        url,
        ping_interval=KEEPALIVE,
        ping_timeout=KEEPALIVE,
        close_timeout=KEEPALIVE,
    )


class Member:
    """Holds this process's channel open while the cloud wants it open.

    A role overrides `receive`, `work` and `finish` to add its own behaviour.
    """

    def __init__(self, role: str, ws: ClientConnection) -> None:
        self.channel: Channel | None = None  # set while the mesh is usable
        self._role = role
        self._ws = ws
        self._log = logging.getLogger(role)
        self._active = asyncio.Event()
        self._part: asyncio.Task[None] | None = None

    async def receive(self, channel: Channel, topic: str, data: bytes) -> None:
        """React to a message. It has already been logged."""

    async def work(self, channel: Channel) -> None:
        """Run while the session is active, until cancelled."""
        await asyncio.Event().wait()

    def finish(self) -> None:
        """Always called at the end. No message reaches `receive` after this."""

    async def start(self, message: dict[str, Any]) -> None:
        """Join in the background, so the caller can go on reading messages."""
        await self.leave()
        self._active = asyncio.Event()
        part = self._take_part(message["session"], message["robot_id"], message["seed"])
        self._part = asyncio.create_task(part, name=f"{self._role} session")

    def activate(self) -> None:
        """Everyone is ready, so publishing may begin."""
        self._active.set()

    async def stop(self, message: dict[str, Any]) -> None:
        await self.leave()
        await self._ws.send(encode("stopped", session=message["session"]))

    async def leave(self) -> None:
        """Stop our server and wait until it is gone. Safe to call at any time."""
        if self._part:
            self._part.cancel()
            await asyncio.wait({self._part})
            self._part = None

    async def _take_part(self, session: str, robot_id: str, seed: str) -> None:
        with suppress(ConnectionClosed):  # the reader sees this too and ends
            try:
                await self._hold_channel(session, robot_id, seed)
            except FAILURES as error:
                failed = encode("failed", session=session, reason=str(error))
                await self._ws.send(failed)

    async def _hold_channel(self, session: str, robot_id: str, seed: str) -> None:
        async with open_channel(
            self._role, session, robot_id, self.receive, seed
        ) as channel:
            try:
                await channel.wait_for_peers()
                self._log.info("linked to both peers in session %s", session)
                self.channel = channel
                await self._ws.send(encode("ready", session=session))
                await channel.while_healthy(self._play(channel))
            finally:
                # First of all, because shutting down the server can take a while.
                channel.open = False
                self.channel = None
                self.finish()

    async def _play(self, channel: Channel) -> None:
        await self._active.wait()
        await channel.announce("joined")
        await self.work(channel)
