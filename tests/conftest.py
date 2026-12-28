import random
import socket
from collections.abc import Iterator
from dataclasses import astuple
from pathlib import Path

import pytest

from common import mesh
from common.topology import PORTS, ports_for


def can_bind(port: int) -> bool:
    with socket.socket() as s:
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

    while True:
        offset = random.randrange(5_000, 30_000)
        if all(map(can_bind, ports(offset))):
            break
    monkeypatch.setattr(mesh, "PORT_OFFSET", offset)
    monkeypatch.setattr(mesh, "LOG_DIR", tmp_path)
    yield offset
    for port in ports(offset):
        with pytest.raises(ConnectionRefusedError):
            socket.create_connection((mesh.HOST, port), timeout=1)
