import socket

import pytest


@pytest.fixture
def port() -> int:
    """Let the OS pick a free port so tests never touch a running demo or lab."""
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]
