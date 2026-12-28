"""The three programs as a reviewer runs them, one process each."""

import os
import signal
import subprocess
import sys
import threading
from collections.abc import Callable, Iterator

import pytest

from common import mesh
from common.topology import PORTS, peer_subscriptions, ports_for

Launch = Callable[..., subprocess.Popen[str]]


@pytest.fixture
def launch(port: int, offset: int) -> Iterator[Launch]:
    """Start a program against this test's own cloud. Nothing outlives the test."""
    running: list[subprocess.Popen[str]] = []

    def start(module: str, **env: str) -> subprocess.Popen[str]:
        address = {
            "CLOUD_PORT": str(port),
            "CLOUD_URL": f"ws://127.0.0.1:{port}",
            "PORT_OFFSET": str(offset),
            "NATS_LOG_DIR": str(mesh.LOG_DIR),
        }
        program = subprocess.Popen(
            [sys.executable, "-m", module],
            env={**os.environ, **address, **env},
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            # As a terminal would. A runner started with `&` ignores Ctrl+C, and
            # its children would inherit that.
            preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_DFL),
        )
        running.append(program)
        return program

    def stop_all() -> None:
        for program in running:
            program.send_signal(signal.SIGINT)  # so it can stop its own server

    watchdog = threading.Timer(30, stop_all)
    watchdog.start()
    yield start
    watchdog.cancel()
    stop_all()
    for program in running:
        try:
            program.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            program.kill()
            program.communicate()


def wait_for(program: subprocess.Popen[str], text: str) -> None:
    """Read output until `text` appears. The fixture kills a program that hangs."""
    assert program.stdout is not None
    seen = []
    for line in program.stdout:
        seen.append(line)
        if text in line:
            return
    pytest.fail(f"never printed {text!r}, only {''.join(seen)}")


def type_line(program: subprocess.Popen[str], line: str) -> None:
    assert program.stdin is not None
    program.stdin.write(line + "\n")
    program.stdin.flush()


def links(offset: int) -> dict[str, set[str]]:
    """Ask each server directly who it is linked to, by role."""
    reports = {r: mesh.read_routez(ports_for(r, offset).monitor) for r in PORTS}
    return {
        role: {name.split("-")[0] for name in peer_subscriptions(report)}
        for role, report in reports.items()
    }


TRIANGLE = {
    "player": {"robot", "user"},
    "robot": {"player", "user"},
    "user": {"player", "robot"},
}
NOTHING = {"player": set(), "robot": set(), "user": set()}


def test_operator_drives_disconnects_and_connects_again(
    launch: Launch, offset: int
) -> None:
    cloud = launch("cloud_service.main")
    wait_for(cloud, "listening")
    robot = launch("robot.main")
    wait_for(robot, "registered")
    user = launch("user.main")

    for _ in range(2):
        type_line(user, "list")
        wait_for(user, "r1 available")
        assert links(offset) == NOTHING  # no server runs until a robot is selected
        type_line(user, "connect r1")
        wait_for(user, "Connected to r1")
        assert links(offset) == TRIANGLE

        wait_for(user, 'robot/r1/sensor {"state": ')
        wait_for(user, 'robot/r1/processed {"state": ')
        for command, speed in ("forward", 1.0), ("stop", 0.0):
            type_line(user, command)
            wait_for(cloud, f'[player] robot/r1/command {{"command": "{command}"}}')
            wait_for(robot, f"motors at {speed}")
            wait_for(user, f'"event": "executed", "command": "{command}"')

        type_line(user, "disconnect")
        wait_for(user, "Session over, user disconnected")

    type_line(user, "quit")
    assert user.wait(timeout=5) == 0


@pytest.mark.parametrize("leaving", ["user.main", "robot.main", "cloud_service.main"])
def test_ctrl_c_during_a_session_leaves_nothing_running(
    leaving: str, launch: Launch, offset: int
) -> None:
    programs = {}
    for module, text in (
        ("cloud_service.main", "listening"),
        ("robot.main", "registered"),
        ("user.main", "Reached the cloud"),
    ):
        programs[module] = launch(module)
        if module == "user.main":
            type_line(programs[module], "connect r1")
        wait_for(programs[module], text)
    wait_for(programs["user.main"], "Connected to r1")

    order = [leaving, *(module for module in programs if module != leaving)]
    for module in order:
        programs[module].send_signal(signal.SIGINT)
    for module in order:
        output, _ = programs[module].communicate(timeout=10)
        assert "Traceback" not in output
    assert programs[leaving].returncode == 0


def test_programs_explain_a_refusal(launch: Launch) -> None:
    wait_for(cloud := launch("cloud_service.main"), "listening")
    wait_for(launch("robot.main"), "registered")
    duplicate = launch("robot.main")
    output, _ = duplicate.communicate(timeout=5)
    assert (duplicate.returncode, "already registered" in output) == (1, True)
    assert cloud.poll() is None


def test_programs_explain_a_missing_cloud(launch: Launch) -> None:
    for module in ("robot.main", "user.main"):
        program = launch(module)
        output, _ = program.communicate(timeout=5)
        assert program.returncode == 1
        assert "could not reach ws://" in output and "Traceback" not in output
