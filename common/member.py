"""What Robot and User have in common: joining a session when the cloud says so."""

import asyncio
import logging
from contextlib import suppress
from typing import Any

from websockets.asyncio.client import ClientConnection
from websockets.exceptions import ConnectionClosed

from common.channel import Channel, open_channel
from common.protocol import encode
from common.runtime import run_together, stop_task


class Member:
    def __init__(self, role: str, ws: ClientConnection) -> None:
        self.role = role
        self.ws = ws
        self.channel: Channel | None = None  # only during a session
        self.active = asyncio.Event()  # set once all three servers are linked
        self.session_task: asyncio.Task[None] | None = None

    async def receive(self, channel: Channel, topic: str, data: bytes) -> None:
        """Handle a message from NATS. Channel has already printed it."""

    async def run_while_active(self, channel: Channel) -> None:
        """Do this member's own work, such as publishing sensor readings."""

    async def handle_cloud_message(self, message: dict[str, Any]) -> None:
        match message["type"]:
            case "start":
                await self.leave_session()
                self.active.clear()
                # In the background, so that we can go on listening to the cloud.
                self.session_task = asyncio.create_task(
                    self.run_session(
                        message["session"],
                        message["robot_id"],
                        message["slot"],
                        message["player_address"],
                    )
                )
            case "active":
                self.active.set()
            case "stop":
                await self.leave_session()
                await self.ws.send(encode("stopped", session=message["session"]))

    async def leave_session(self) -> None:
        """Stop our NATS server and wait until it is gone."""
        if self.channel:
            self.channel.open = False
        if self.session_task:
            await stop_task(self.session_task)
            self.session_task = None

    async def run_session(
        self, session: str, robot_id: str, slot: int, player_address: str
    ) -> None:
        """Start our NATS server, take part in the session, and stop the server."""
        try:
            async with open_channel(
                self.role, session, robot_id, slot, self.receive, player_address
            ) as channel:
                await self.take_part(channel)
        except Exception as error:
            await self.report_failure(session, error)

    async def take_part(self, channel: Channel) -> None:
        """Link up with the others, then work until something fails or we must stop."""
        self.channel = channel
        try:
            await channel.wait_for_peers()
            logging.getLogger(self.role).info("linked to both peers")
            await self.ws.send(encode("ready", session=channel.session))
            await self.active.wait()
            await channel.publish_status("joined")
            await run_together(channel.watch(), self.run_while_active(channel))
        except Exception as error:
            # Tell the cloud now, because stopping a frozen NATS server takes a while.
            await self.report_failure(channel.session, error)
        finally:
            channel.open = False
            self.channel = None

    async def report_failure(self, session: str, error: Exception) -> None:
        if isinstance(error, ConnectionClosed):
            return  # the cloud is gone, so there is nobody to tell
        reason = str(error) or repr(error)
        logging.getLogger(self.role).warning("session failed, %s", reason)
        with suppress(ConnectionClosed):
            await self.ws.send(encode("failed", session=session, reason=reason))
