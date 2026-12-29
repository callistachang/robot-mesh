"""One triangle, from selecting a robot until all three servers are gone."""

import asyncio
import logging
import secrets
from contextlib import suppress
from dataclasses import dataclass, field
from typing import Any

from websockets.asyncio.server import ServerConnection
from websockets.exceptions import ConnectionClosed

from cloud_service import player
from common import mesh
from common.channel import FAILURES, Channel, open_channel
from common.protocol import encode

READY_TIMEOUT = 20.0  # longer than one member's own start and link timeouts
STOP_TIMEOUT = 5.0  # longer than one member's own shutdown timeout

log = logging.getLogger("cloud")


def one_event_each() -> dict[str, asyncio.Event]:
    return {"robot": asyncio.Event(), "user": asyncio.Event()}


@dataclass
class Session:
    robot_id: str
    members: dict[str, ServerConnection]  # by role, "robot" and "user"
    id: str = field(default_factory=lambda: secrets.token_hex(4))
    ready: dict[str, asyncio.Event] = field(default_factory=one_event_each)
    accepting: asyncio.Event = field(default_factory=asyncio.Event)  # Robot, commands
    stopped: dict[str, asyncio.Event] = field(default_factory=one_event_each)
    ended: asyncio.Event = field(default_factory=asyncio.Event)
    end_reason: str = ""

    def end(self, reason: str) -> None:
        """Ask for the session to end. The first reason wins."""
        if not self.ended.is_set():
            self.end_reason = reason
            self.ended.set()

    def end_or_add(self, problem: str) -> None:
        """End the session over this, or mention it too if that is already happening."""
        if self.ended.is_set():
            self.end_reason += f"; {problem}"
        else:
            self.end(problem)

    def record(self, role: str, message: dict[str, Any]) -> None:
        """Note what a member reports, unless it is left over from another session."""
        if message.get("session") != self.id:
            return
        match message["type"]:
            case "ready":
                self.ready[role].set()
            case "accepting":
                self.accepting.set()
            case "stopped":
                self.stopped[role].set()
            case "failed":
                reason = message.get("reason", "no reason given")
                self.end_or_add(f"{role} failed, {reason}")

    def lost(self, role: str) -> None:
        """This member can no longer answer, so don't wait for it."""
        if role == "robot" and not self.stopped[role].is_set():
            self.end_or_add("robot connection lost")  # its motors may be running
        else:
            self.end(f"{role} connection lost")
        self.stopped[role].set()

    async def run(self) -> str:
        """Run the session until something ends it, and say what did."""
        try:
            async with open_channel(
                "player", self.id, self.robot_id, player.receive, self._player_failed
            ) as channel:
                # Player is listening now, so the others have something to dial.
                going_live = asyncio.create_task(self._go_live(channel))
                try:
                    await self.ended.wait()
                finally:
                    going_live.cancel()
                    await self._stop_members()
        except FAILURES as error:
            self._player_failed(error)
        return self.end_reason

    def _player_failed(self, error: Exception) -> None:
        self.end(f"player failed, {error}")

    async def _go_live(self, channel: Channel) -> None:
        """Start the others, let everyone publish once linked, then keep watch."""
        try:
            for role in self.members:
                await self._tell(
                    role,
                    "start",
                    session=self.id,
                    robot_id=self.robot_id,
                    seed=mesh.player_route(),
                )
            async with asyncio.timeout(READY_TIMEOUT):
                await channel.wait_for_peers()
                await self.ready["robot"].wait()
                await self.ready["user"].wait()
                # Robot first. Once User is told, a command may follow at once, and
                # it comes over NATS, where it could overtake what we tell Robot.
                await self._tell("robot", "active", robot_id=self.robot_id)
                await self.accepting.wait()
            log.info("session %s active, all three servers are linked", self.id)
            await self._tell("user", "active", robot_id=self.robot_id)
            await channel.announce("joined")
            await channel.watch()
        except TimeoutError:
            late = [role for role, ready in self.ready.items() if not ready.is_set()]
            # If both were ready, it was Robot that did not go on to accept commands.
            self.end(f"timed out waiting for {' and '.join(late or ['robot'])}")
        except FAILURES as error:
            self._player_failed(error)
        except Exception:
            log.exception("session %s crashed", self.id)
            self.end("internal error in the cloud")

    async def _stop_members(self) -> None:
        """Have the others stop their servers. Only they can signal them."""
        for role in self.members:
            await self._tell(role, "stop", session=self.id)
        try:
            async with asyncio.timeout(STOP_TIMEOUT):
                await self.stopped["robot"].wait()
                await self.stopped["user"].wait()
        except TimeoutError:
            silent = [role for role, done in self.stopped.items() if not done.is_set()]
            self.end_or_add(f"{' and '.join(silent)} never confirmed stopping")

    async def _tell(self, role: str, kind: str, **fields: str) -> None:
        with suppress(ConnectionClosed):  # its handler reports the loss
            await self.members[role].send(encode(kind, **fields))
