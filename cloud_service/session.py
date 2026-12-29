"""One triangle, from selecting a robot until all three servers are gone.

Assumption: if any part fails, the whole session ends. With one side broken, everything
could still look fine while the robot keeps driving. Ending is simple and safe, and the
user can connect again.
"""

import asyncio
import logging
import secrets
from contextlib import suppress
from typing import Any

from websockets.asyncio.server import ServerConnection
from websockets.exceptions import ConnectionClosed

from cloud_service import player
from common import mesh
from common.channel import Channel, open_channel
from common.protocol import encode

READY_TIMEOUT = 20.0  # longer than one member's own start and link timeouts
STOP_TIMEOUT = 5.0  # longer than one member's own shutdown timeout

log = logging.getLogger("cloud")


class Session:
    def __init__(
        self, robot_id: str, slot: int, members: dict[str, ServerConnection]
    ) -> None:
        self.id = secrets.token_hex(4)
        self.robot_id = robot_id
        self.slot = slot  # decides which ports the three servers use
        self.members = members  # the WebSockets of "robot" and "user"
        self.ready = {"robot": asyncio.Event(), "user": asyncio.Event()}
        self.stopped = {"robot": asyncio.Event(), "user": asyncio.Event()}
        self.ended = asyncio.Event()
        self.end_reason = ""

    def end(self, reason: str) -> None:
        """Ask for the session to end. The first reason wins."""
        if not self.ended.is_set():
            self.end_reason = reason
            self.ended.set()

    def handle_report(self, role: str, message: dict[str, Any]) -> None:
        """Handle a message from a member, unless it is about an older session."""
        if message.get("session") != self.id:
            return
        match message["type"]:
            case "ready":
                self.ready[role].set()
            case "stopped":
                self.stopped[role].set()
            case "failed":
                self.end(f"{role} failed, {message.get('reason', 'no reason given')}")

    def handle_lost_connection(self, role: str) -> None:
        self.end(f"{role} connection lost")
        self.stopped[role].set()  # it can no longer answer, so don't wait for it

    async def run(self) -> str:
        """Run the session until something ends it, and return the reason."""
        try:
            async with open_channel(
                "player", self.id, self.robot_id, self.slot, player.receive
            ) as channel:
                # Player's server is running now, so the others can connect to it.
                task = asyncio.create_task(self.connect_members(channel))
                try:
                    await self.ended.wait()
                finally:
                    task.cancel()
                    await self.stop_members()
        except Exception as error:
            self.end(f"player failed, {error}")
        return self.end_reason

    async def connect_members(self, channel: Channel) -> None:
        """Have Robot and User start their servers, then watch the triangle."""
        try:
            for role in self.members:
                await self.send_to(
                    role,
                    "start",
                    session=self.id,
                    robot_id=self.robot_id,
                    slot=self.slot,
                    player_address=mesh.player_address(self.slot),
                )
            if not await self.wait_for_both(self.ready, READY_TIMEOUT):
                late = [role for role in self.ready if not self.ready[role].is_set()]
                self.end(f"timed out waiting for {' and '.join(late)}")
                return
            await channel.wait_for_peers()

            log.info("session %s active, all three servers are linked", self.id)
            for role in self.members:
                await self.send_to(role, "active", robot_id=self.robot_id)
            await channel.publish_status("joined")
            await channel.watch()
        except Exception as error:
            self.end(f"player failed, {error}")

    async def stop_members(self) -> None:
        """Have Robot and User stop their servers, and wait until they have."""
        for role in self.members:
            await self.send_to(role, "stop", session=self.id)
        if not await self.wait_for_both(self.stopped, STOP_TIMEOUT):
            log.warning("session %s ended without every member confirming", self.id)

    async def wait_for_both(
        self, events: dict[str, asyncio.Event], timeout: float
    ) -> bool:
        """Wait for Robot's and User's event. False if that takes too long."""
        both = asyncio.gather(events["robot"].wait(), events["user"].wait())
        try:
            await asyncio.wait_for(both, timeout)
            return True
        except TimeoutError:
            return False

    async def send_to(self, role: str, kind: str, **fields: Any) -> None:
        with suppress(ConnectionClosed):  # the cloud notices a lost connection itself
            await self.members[role].send(encode(kind, **fields))
