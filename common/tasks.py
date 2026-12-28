"""Small asyncio and signal helpers shared by the three programs."""

import asyncio
import signal
from collections.abc import Coroutine
from typing import Any


async def until_first(*parts: Coroutine[Any, Any, object]) -> None:
    """Run parts together until one finishes, then cancel the rest.

    An error in a finished part is raised, the earliest listed first.
    """
    tasks = [asyncio.create_task(part) for part in parts]
    try:
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        finished = [task for task in tasks if task.done()]
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.wait(tasks)
    for task in finished:
        task.result()


def exit_cleanly_when_told_to() -> None:
    """Treat `kill`, `docker stop` and a closed terminal like Ctrl+C.

    By default they end Python on the spot, without running any cleanup.
    """
    for number in signal.SIGTERM, signal.SIGHUP:
        signal.signal(number, lambda *_: signal.raise_signal(signal.SIGINT))
