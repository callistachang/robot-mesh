"""Settings and small helpers that the command-line programs share."""

import asyncio
import os
import signal
from collections.abc import Coroutine
from typing import Any

from websockets.asyncio.client import connect

CLOUD_URL = os.getenv("CLOUD_URL", "ws://127.0.0.1:8000")
ROBOT_ID = os.getenv("ROBOT_ID", "r1")
KEEPALIVE = float(os.getenv("KEEPALIVE", "2"))  # seconds


def connect_cloud(url: str = CLOUD_URL) -> connect:
    return connect(
        url, ping_interval=KEEPALIVE, ping_timeout=KEEPALIVE, close_timeout=KEEPALIVE
    )


def install_signal_handlers() -> None:
    # `kill`, `docker stop` and closing the terminal should clean up like Ctrl+C does.
    # A script's background jobs ignore Ctrl+C, so turn that back on first.
    signal.signal(signal.SIGINT, signal.default_int_handler)
    for sig in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, lambda *_: signal.raise_signal(signal.SIGINT))


async def stop_task(task: asyncio.Task[Any]) -> None:
    """Cancel a task and wait until it has cleaned up."""
    task.cancel()
    await asyncio.wait([task])


async def run_together(*jobs: Coroutine[Any, Any, None]) -> None:
    """Run jobs at the same time. If one fails, stop the others and raise its error."""
    tasks = [asyncio.create_task(job) for job in jobs]
    try:
        await asyncio.gather(*tasks)
    finally:
        for task in tasks:
            await stop_task(task)
