import itertools
import os
import socket
from collections.abc import Iterator
from dataclasses import astuple
from pathlib import Path

import pytest

from common import mesh
from common.topology import PORTS, ports_for


def can_bind(port: int) -> bool:
    with socket.socket() as s:
        # Like nats-server, accept a port that is only waiting out an old connection.
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            s.bind((mesh.HOST, port))
        except OSError:
            return False
        return True


@pytest.fixture
def port() -> int:
    """Let the OS pick a free port so tests never touch a running demo or lab."""
    with socket.socket() as s:
        s.bind((mesh.HOST, 0))
        return s.getsockname()[1]


@pytest.fixture
def offset(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[int]:
    """Move all nine NATS ports somewhere free, and insist they are free again after."""

    def ports(offset: int) -> list[int]:
        return [port for role in PORTS for port in astuple(ports_for(role, offset))]

    # The process ID picks a block of ports, so test runs in parallel never share one.
    # Each block is 10 ports wide, and the three port ranges are 2000 apart.
    for block in itertools.count(os.getpid(), step=100):
        thousands, tens = divmod(block % 1000, 200)
        offset = 6000 * thousands + 10 * tens + 5  # never the demo's own ports
        if all(map(can_bind, ports(offset))):
            break
    monkeypatch.setattr(mesh, "PORT_OFFSET", offset)
    monkeypatch.setattr(mesh, "LOG_DIR", tmp_path)
    yield offset
    for port in ports(offset):
        with pytest.raises(ConnectionRefusedError):
            socket.create_connection((mesh.HOST, port), timeout=1)
