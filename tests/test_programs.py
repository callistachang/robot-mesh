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

Launch = Callable[..., subprocess.Popen[str]]


@pytest.fixture
def launch(port: int, nats_ports: None) -> Iterator[Launch]:
    """Start a program against this test's own cloud. Nothing outlives the test."""
    running: list[subprocess.Popen[str]] = []

    def start(module: str, **env: str) -> subprocess.Popen[str]:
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
            program.wait()


def wait_for(program: subprocess.Popen[str], text: str) -> None:
    """Read output until `text` appears. The fixture kills a program that hangs."""
    output = program.stdout or program.stderr
    assert output is not None
    seen = []
    for line in output:
        seen.append(line)
        if text in line:
            return
    pytest.fail(f"never printed {text!r}, only {''.join(seen)}")


def type_line(program: subprocess.Popen[str], line: str) -> None:
    assert program.stdin is not None
    program.stdin.write(line + "\n")
    program.stdin.flush()


def links() -> dict[str, set[str]]:
    """Ask each server directly who it is linked to, by role."""
    reports = {
        role: mesh.ask_server(ports.monitor, "/routez?subs=1")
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
NOTHING = {"player": set(), "robot": set(), "user": set()}


def test_operator_drives_disconnects_and_connects_again(
    launch: Launch, nats_ports: None
) -> None:
    cloud = launch("cloud_service.main")
    wait_for(cloud, "listening")
    robot = launch("robot.main")
    wait_for(robot, "registered")
    user = launch("user.main")

    for _ in range(2):
        type_line(user, "list")
        wait_for(user, "r1 available")
        assert links() == NOTHING  # no server runs until a robot is selected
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


@pytest.mark.parametrize("leaving", ["user.main", "robot.main", "cloud_service.main"])
@pytest.mark.parametrize("number", [signal.SIGINT, signal.SIGTERM, signal.SIGHUP])
def test_ending_a_program_during_a_session_leaves_nothing_running(
    leaving: str, number: int, launch: Launch, nats_ports: None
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
        programs[module].send_signal(number)
    for module in order:
        output, _ = programs[module].communicate(timeout=10)
        assert "Traceback" not in output and "internal error" not in output
    assert programs[leaving].returncode == 0


def test_kill_works_on_a_program_started_in_the_background(port: int) -> None:
    for module in "cloud_service.main", "robot.main":
        program = subprocess.Popen(
            [sys.executable, "-m", module],
            env={
                **os.environ,
                "CLOUD_PORT": str(port),
                "CLOUD_URL": f"ws://127.0.0.1:{port}",  # not a cloud someone is using
            },
            stderr=subprocess.PIPE,
            text=True,
            # What a script's `&` does to the programs it starts.
            preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_IGN),
        )
        try:
            wait_for(program, "[")  # running, so its handlers are in place
            program.terminate()
            assert program.wait(timeout=5) == 0
        finally:
            program.kill()
            program.communicate()


def test_a_frozen_cloud_cannot_hold_up_a_stop(
    launch: Launch, nats_ports: None
) -> None:
    cloud = launch("cloud_service.main", KEEPALIVE="30")  # so the session stays up
    wait_for(cloud, "listening")
    robot = launch("robot.main", KEEPALIVE="30")
    wait_for(robot, "registered")
    user = launch("user.main", KEEPALIVE="30")
    type_line(user, "connect r1")
    wait_for(user, "Connected to r1")
    type_line(user, "forward")
    wait_for(robot, "motors at 1.0")

    cloud.send_signal(signal.SIGSTOP)
    try:
        type_line(user, "list")  # which will not be answered
        type_line(user, "stop")
        wait_for(robot, '"command": "stop"')
        wait_for(robot, "motors at 0.0")
    finally:
        cloud.send_signal(signal.SIGCONT)


def test_programs_explain_a_refusal(launch: Launch) -> None:
    wait_for(cloud := launch("cloud_service.main"), "listening")
    wait_for(launch("robot.main"), "registered")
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
    wait_for(launch("cloud_service.main", KEEPALIVE="0.3"), "listening")
    robot = launch("robot.main")
    wait_for(robot, "registered")
    user = launch("user.main")
    type_line(user, "connect r1")
    wait_for(user, "Connected to r1")
    type_line(user, "forward")
    wait_for(robot, "motors at 1.0")

    user.send_signal(signal.SIGSTOP)
    try:
        wait_for(robot, "motors stopped")
    finally:
        user.send_signal(signal.SIGCONT)
    assert user.wait(timeout=5) == 1  # it wakes up to a closed connection


def test_benchmark_measures_a_real_robot_and_leaves_it_free(launch: Launch) -> None:
    wait_for(launch("cloud_service.main"), "listening")
    robot = launch("robot.main")
    wait_for(robot, "registered")

    for timeout, confirmed in ("2", 5), ("0", 0):  # with no patience, all time out
        benchmark = launch(
            "benchmarks.latency", BENCH_COMMANDS="5", BENCH_TIMEOUT=timeout
        )
        output, _ = benchmark.communicate(timeout=10)
        assert "attempts   5" in output and f"confirmed  {confirmed}" in output
        assert ("p95" in output) is (confirmed > 0)
        assert benchmark.returncode == (0 if confirmed else 1)
        wait_for(robot, "motors stopped")


def test_benchmark_explains_a_missing_robot(launch: Launch) -> None:
    wait_for(launch("cloud_service.main"), "listening")
    benchmark = launch("benchmarks.latency")
    output, _ = benchmark.communicate(timeout=10)
    assert benchmark.returncode == 1
    assert "no robot called r1" in output and "Traceback" not in output


def test_kill_during_a_benchmark_leaves_nothing_running(launch: Launch) -> None:
    wait_for(launch("cloud_service.main"), "listening")
    robot = launch("robot.main")
    wait_for(robot, "registered")
    benchmark = launch("benchmarks.latency", BENCH_COMMANDS="1000000")
    wait_for(robot, "motors at 0.0")
    benchmark.terminate()
    output, _ = benchmark.communicate(timeout=10)
    assert benchmark.returncode == 1 and "stopped early" in output
    wait_for(robot, "motors stopped")
