"""One triangle, from selecting a robot until all three servers are gone."""

import asyncio
import logging
import secrets
from contextlib import suppress

from websockets.asyncio.server import ServerConnection
from websockets.exceptions import ConnectionClosed

from cloud_service import player
from cloud_service.core import Failed, Progress, Ready, Stopped
from common import mesh
from common.channel import FAILURES, Channel, open_channel
from common.protocol import encode
from common.tasks import until_first

READY_TIMEOUT = 20.0  # longer than one member's own start and link timeouts
STOP_TIMEOUT = 5.0  # longer than one member's own shutdown timeout

log = logging.getLogger("cloud")


class Session:
    def __init__(
        self, robot_id: str, robot: ServerConnection, user: ServerConnection
    ) -> None:
        self.id = secrets.token_hex(4)
        self.robot_id = robot_id
        self.members = {"robot": robot, "user": user}
        self._ready = {role: asyncio.Event() for role in self.members}
        self._stopped = {role: asyncio.Event() for role in self.members}
        self._ended: asyncio.Future[str] = asyncio.get_running_loop().create_future()

    def end(self, reason: str) -> None:
        """Ask for the session to end. The first reason wins."""
        if not self._ended.done():
            self._ended.set_result(reason)

    def record(self, role: str, progress: Progress) -> None:
        match progress:
            case Ready():
                self._ready[role].set()
            case Failed(reason):
                self.end(f"{role} failed, {reason}")
            case Stopped():
                self._stopped[role].set()

    def lost(self, role: str) -> None:
        """This member can no longer answer, so don't wait for it."""
        self._stopped[role].set()
        self.end(f"{role} connection lost")

    async def run(self) -> str:
        """Hold the triangle together until something ends it, and say what did."""
        try:
            async with open_channel(
                "player", self.id, self.robot_id, player.receive
            ) as channel:
                try:
                    await self._tell(
                        encode(
                            "start",
                            session=self.id,
                            robot_id=self.robot_id,
                            seed=mesh.player_route(),
                        )
                    )
                    await self._activate(channel)
                    await channel.while_healthy(self._until_ended())
                finally:
                    await self._stop_members()
        except FAILURES as error:
            self.end(f"player failed, {error}")
        return await self._ended

    async def _until_ended(self) -> None:
        # Shielded, because cancelling this wait must not cancel the reason itself.
        await asyncio.shield(self._ended)

    async def _until_ready(self, channel: Channel) -> None:
        await channel.wait_for_peers()
        for ready in self._ready.values():
            await ready.wait()

    async def _activate(self, channel: Channel) -> None:
        """Let everyone publish once all three sides can reach their receivers."""
        try:
            async with asyncio.timeout(READY_TIMEOUT):
                await until_first(self._until_ended(), self._until_ready(channel))
        except TimeoutError:
            late = [role for role, ready in self._ready.items() if not ready.is_set()]
            self.end(f"timed out waiting for {' and '.join(late)}")
        if self._ended.done():
            return
        log.info("session %s active, all three servers are linked", self.id)
        await self._tell(encode("active", robot_id=self.robot_id))
        await channel.announce("joined")

    async def _stop_members(self) -> None:
        """Have the others stop their servers. Only they can signal them."""
        await self._tell(encode("stop", session=self.id))
        try:
            async with asyncio.timeout(STOP_TIMEOUT):
                for stopped in self._stopped.values():
                    await stopped.wait()
        except TimeoutError:
            log.warning("session %s ended without every member confirming", self.id)

    async def _tell(self, message: str) -> None:
        for ws in self.members.values():
            with suppress(ConnectionClosed):  # its handler reports the loss
                await ws.send(message)
