"""Robot's and User's part in a session, on instructions from the cloud."""

import asyncio
import logging
from contextlib import suppress
from typing import Any

from websockets.asyncio.client import ClientConnection
from websockets.exceptions import ConnectionClosed

from common import mesh
from common.protocol import encode
from common.topology import peers_of


class Member:
    """Runs this process's NATS server while the cloud wants it running."""

    def __init__(self, role: str, ws: ClientConnection) -> None:
        self._role = role
        self._ws = ws
        self._log = logging.getLogger(role)
        self._part: asyncio.Task[None] | None = None

    async def start(self, message: dict[str, Any]) -> None:
        """Join in the background, so the caller can go on reading messages."""
        await self.leave()
        part = self._take_part(message["session"], message["seed"])
        self._part = asyncio.create_task(part, name=f"{self._role} session")

    async def stop(self, message: dict[str, Any]) -> None:
        await self.leave()
        await self._ws.send(encode("stopped", session=message["session"]))

    async def leave(self) -> None:
        """Stop our server and wait until it is gone. Safe to call at any time."""
        if self._part:
            self._part.cancel()
            await asyncio.wait({self._part})
            self._part = None

    async def _take_part(self, session: str, seed: str) -> None:
        with suppress(ConnectionClosed):  # the reader sees this too and ends
            try:
                async with mesh.nats_server(self._role, session, seed):
                    await mesh.wait_for_peers(self._role, session)
                    peers = " and ".join(sorted(peers_of(self._role, session)))
                    self._log.info("linked to %s", peers)
                    await self._ws.send(encode("ready", session=session))
                    await asyncio.Event().wait()  # hold until cancelled
            except (OSError, mesh.ServerError) as error:
                failed = encode("failed", session=session, reason=str(error))
                await self._ws.send(failed)
