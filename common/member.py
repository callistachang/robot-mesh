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
        """Runs when the session ends. No message reaches `receive` after this.

        If it fails, the cloud is told, and our server is stopped all the same.
        """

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
            if self.channel:
                self.channel.open = False  # at once, the task takes a moment to end
            self.task.cancel()
            await asyncio.wait({self.task})
            self.task = None

    async def _take_part(self, session: str, robot_id: str, seed: str) -> None:
        """Run our side of the session, clean up, and report anything that failed."""
        failures: asyncio.Queue[Exception] = asyncio.Queue()
        try:
            async with open_channel(
                self.role, session, robot_id, self.receive, failures.put_nowait, seed
            ) as channel:
                problems: list[Exception] = []  # in the order they happened
                try:
                    async with asyncio.TaskGroup() as group:  # one fails, all stop
                        group.create_task(_raise_first(failures))
                        await self._join(channel, group)
                except* ConnectionClosed:
                    pass  # the cloud is gone, and whoever reads from it will notice too
                except* Exception as failed:
                    problems.extend(failed.exceptions)
                finally:  # also when we were told to stop, and only `finish` fails
                    channel.open = False
                    self.channel = None
                    try:
                        self.finish()
                    except Exception as error:  # the server still has to stop
                        problems.append(error)
                    # Before the server stops too. A frozen one takes a while, and
                    # Robot drives on until the cloud knows that User has failed.
                    if problems:
                        await self._report(session, problems)
        except Exception as error:  # our server did not start, or not stop
            await self._report(session, [error])

    async def _report(self, session: str, problems: list[Exception]) -> None:
        reason = "; ".join(str(problem) or repr(problem) for problem in problems)
        logging.getLogger(self.role).warning("session failed, %s", reason)
        with suppress(ConnectionClosed):
            await self.ws.send(encode("failed", session=session, reason=reason))

    async def _join(self, channel: Channel, group: asyncio.TaskGroup) -> None:
        await channel.wait_for_peers()
        logging.getLogger(self.role).info("linked to both peers")
        self.channel = channel
        await self.ws.send(encode("ready", session=channel.session))
        await self.active.wait()
        await channel.announce("joined")
        group.create_task(channel.watch())
        await self.work(channel)


async def _raise_first(failures: asyncio.Queue[Exception]) -> None:
    raise await failures.get()
