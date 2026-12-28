"""The three programs as a reviewer runs them, one process each."""

import os
import signal
import subprocess
import sys
from collections.abc import Callable, Iterator

import pytest

Launch = Callable[..., subprocess.Popen[str]]


@pytest.fixture
def launch(port: int) -> Iterator[Launch]:
    """Start a program against this test's own cloud. Nothing outlives the test."""
    running: list[subprocess.Popen[str]] = []

    def start(module: str, **env: str) -> subprocess.Popen[str]:
        address = {"CLOUD_PORT": str(port), "CLOUD_URL": f"ws://127.0.0.1:{port}"}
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

    yield start
    for program in running:
        program.kill()
        program.communicate()


def wait_for_line(program: subprocess.Popen[str], text: str) -> None:
    assert program.stdout is not None
    assert text in program.stdout.readline()


def test_operator_finds_robots_and_ctrl_c_stops_everything(launch: Launch) -> None:
    cloud = launch("cloud_service.main")
    wait_for_line(cloud, "listening")
    robots = [launch("robot.main", ROBOT_ID=robot_id) for robot_id in ("r1", "r2")]
    for robot in robots:
        wait_for_line(robot, "registered")

    duplicate = launch("robot.main", ROBOT_ID="r1")
    output, _ = duplicate.communicate(timeout=5)
    assert (duplicate.returncode, "already registered" in output) == (1, True)

    for typed in "list\nquit\n", "list\n":  # the second ends with Ctrl+D
        user = launch("user.main")
        output, _ = user.communicate(typed, timeout=5)
        assert (user.returncode, "r1\nr2\n" in output) == (0, True)

    for program in (*robots, cloud):
        program.send_signal(signal.SIGINT)
        output, _ = program.communicate(timeout=5)
        assert (program.returncode, "Traceback" in output) == (0, False)


def test_programs_explain_a_missing_cloud(launch: Launch) -> None:
    for module in ("robot.main", "user.main"):
        program = launch(module)
        output, _ = program.communicate(timeout=5)
        assert program.returncode == 1
        assert "could not reach ws://" in output and "Traceback" not in output
