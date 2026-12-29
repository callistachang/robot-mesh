"""The three programs as a reviewer runs them, one process each."""

import os
import signal
import subprocess
import sys
import threading
from collections.abc import Callable, Iterator

import pytest

from common import mesh
from common.mesh import peer_subscriptions
from tests.participants import nats_ports_in_use

Program = subprocess.Popen[str]
Launch = Callable[..., Program]


@pytest.fixture
def launch(port: int, nats_ports: None) -> Iterator[Launch]:
    """Start a program against this test's own cloud. Nothing outlives the test."""
    running: list[Program] = []

    def start(module: str, **env: str) -> Program:
        address = {
            "CLOUD_PORT": str(port),
            "CLOUD_URL": f"ws://127.0.0.1:{port}",
            "NATS_LOG_DIR": str(mesh.LOG_DIR),
        }
        program = subprocess.Popen(
            [sys.executable, "-m", module],
            env={**os.environ, **address, **env},
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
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
            program.wait()


def wait_for(program: Program, text: str) -> None:
    """Read output until `text` appears. The fixture kills a program that hangs."""
    output = program.stdout or program.stderr
    assert output is not None
    seen = []
    for line in output:
        seen.append(line)
        if text in line:
            return
    pytest.fail(f"never printed {text!r}, only {''.join(seen)}")


def type_line(program: Program, line: str) -> None:
    assert program.stdin is not None
    program.stdin.write(line + "\n")
    program.stdin.flush()


def links() -> dict[str, set[str]]:
    """Ask each server directly who it is linked to, by role."""
    reports = {
        role: mesh.read_monitor(ports.monitor, "/routez?subs=1")
        for role, ports in mesh.PORTS.items()
    }
    return {
        role: {name.split("-")[0] for name in peer_subscriptions(report)}
        for role, report in reports.items()
    }


TRIANGLE = {
    "player": {"robot", "user"},
    "robot": {"player", "user"},
    "user": {"player", "robot"},
}


def start_cloud_and_robot(launch: Launch, **env: str) -> tuple[Program, Program]:
    cloud = launch("cloud_service.main", **env)
    wait_for(cloud, "listening")
    robot = launch("robot.main", **env)
    wait_for(robot, "registered")
    return cloud, robot


def start_driving(launch: Launch, **env: str) -> tuple[Program, Program, Program]:
    cloud, robot = start_cloud_and_robot(launch, **env)
    user = launch("user.main", **env)
    type_line(user, "connect r1")
    wait_for(user, "Connected to r1")
    type_line(user, "forward")
    wait_for(robot, "motors at 1.0")
    return cloud, robot, user


def test_operator_drives_disconnects_and_connects_again(launch: Launch) -> None:
    cloud, robot = start_cloud_and_robot(launch)
    user = launch("user.main")

    type_line(user, "forward")
    wait_for(user, "connect to a robot first")
    type_line(user, "connect missing")
    wait_for(user, "no robot called missing")
    type_line(user, "fly")
    wait_for(user, "Unknown command")
    for _ in range(2):
        type_line(user, "list")
        wait_for(user, "r1 available")
        assert nats_ports_in_use() == []  # no server runs until a robot is selected
        type_line(user, "connect r1")
        wait_for(user, "Connected to r1")
        assert links() == TRIANGLE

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


@pytest.mark.parametrize(
    "leaving,number",
    [("user", signal.SIGHUP), ("robot", signal.SIGTERM), ("cloud", signal.SIGINT)],
)
def test_one_process_leaving_ends_the_mesh(
    leaving: str, number: int, launch: Launch
) -> None:
    cloud, robot, user = start_driving(launch)

    # Signal only one process. Its peers must close their brokers on their own.
    process = {"user": user, "robot": robot, "cloud": cloud}[leaving]
    process.send_signal(number)
    wait_for(robot, "motors stopped")
    if leaving == "cloud":
        wait_for(robot, "no cloud")
        assert user.wait(timeout=5) != 0
    else:
        wait_for(cloud, "over,")
        if leaving == "robot":
            wait_for(user, "Session over")
    assert process.wait(timeout=5) == 0
    assert nats_ports_in_use() == []


def test_programs_explain_a_refusal(launch: Launch) -> None:
    cloud, _ = start_cloud_and_robot(launch)
    duplicate = launch("robot.main")
    output, _ = duplicate.communicate(timeout=5)
    assert (duplicate.returncode, "already registered" in output) == (1, True)
    assert cloud.poll() is None


def test_user_and_robot_explain_what_they_cannot_reach(launch: Launch) -> None:
    for module, env, complaint in (
        ("user.main", {}, "could not reach ws://"),
        ("robot.main", {"CLOUD_URL": "nonsense"}, "nonsense isn't a valid URI"),
    ):
        program = launch(module, **env)
        output, _ = program.communicate(timeout=5)
        assert program.returncode == 1
        assert complaint in output and "Traceback" not in output


def test_robot_waits_for_the_cloud_and_survives_its_restart(launch: Launch) -> None:
    robot = launch("robot.main", RECONNECT_DELAY="0.2")
    wait_for(robot, "no cloud")  # started first, so there is nobody to register with
    for _ in range(2):
        cloud = launch("cloud_service.main")
        wait_for(robot, "registered")
        user = launch("user.main")
        type_line(user, "connect r1")
        wait_for(user, "Connected to r1")
        cloud.send_signal(signal.SIGINT)
        wait_for(robot, "motors stopped")
        wait_for(robot, "no cloud")
        cloud.communicate(timeout=5)
        user.communicate(timeout=5)


def test_a_frozen_operator_cannot_keep_the_robot_driving(launch: Launch) -> None:
    _, robot, user = start_driving(launch, KEEPALIVE="0.3")

    user.send_signal(signal.SIGSTOP)
    try:
        wait_for(robot, "motors stopped")
    finally:
        user.send_signal(signal.SIGCONT)
    assert user.wait(timeout=5) == 1  # it wakes up to a closed connection


def test_benchmark_measures_a_real_robot_and_leaves_it_free(launch: Launch) -> None:
    _, robot = start_cloud_and_robot(launch)

    benchmark = launch("benchmarks.latency", BENCH_COMMANDS="5")
    output, _ = benchmark.communicate(timeout=10)
    assert "attempts   5" in output and "confirmed  5" in output and "p95" in output
    assert benchmark.returncode == 0
    wait_for(robot, "motors stopped")


def test_benchmark_explains_a_missing_robot(launch: Launch) -> None:
    wait_for(launch("cloud_service.main"), "listening")
    benchmark = launch("benchmarks.latency")
    output, _ = benchmark.communicate(timeout=10)
    assert benchmark.returncode == 1
    assert "no robot called r1" in output and "Traceback" not in output
