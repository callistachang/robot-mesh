import socket
from collections.abc import Iterator
from pathlib import Path

import pytest

from common import mesh


@pytest.fixture
def port() -> int:
    """A free port for the cloud."""
    with socket.socket() as s:
        s.bind((mesh.HOST, 0))
        return s.getsockname()[1]


def nats_ports_in_use() -> list[int]:
    in_use = []
    for ports in mesh.PORTS.values():
        for port in (ports.client, ports.route, ports.monitor):
            with socket.socket() as s:
                if s.connect_ex((mesh.HOST, port)) == 0:
                    in_use.append(port)
    return in_use


@pytest.fixture
def nats_ports(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[None]:
    """For tests that start NATS servers. Fails one that leaves a server behind."""
    if in_use := nats_ports_in_use():
        pytest.fail(f"close the demo before running the tests, ports {in_use} are in use")
    monkeypatch.setattr(mesh, "LOG_DIR", tmp_path)
    yield
    assert nats_ports_in_use() == []
