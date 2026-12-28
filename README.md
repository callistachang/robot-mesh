# Robot, Cloud and User mesh

Work in progress. A user can list robots, select one, watch its sensor and drive it.
Selecting a robot starts three `nats-server` processes, one each for Player, Robot
and User, and links them in a triangle. The cloud sets that up over WebSocket, then
readings and commands travel directly between the three.

## Setup

You need [uv](https://docs.astral.sh/uv/) and the `nats-server` executable,
tested with v2.15.4. Install the server with `brew install nats-server` or from
the [NATS releases](https://github.com/nats-io/nats-server/releases). The `nats`
CLI is a different program. If the server is not on your PATH, set `NATS_BIN` to
its full path.

```sh
uv sync
uv run nats-server -v
```

`uv sync` creates `.venv` with the exact versions in `uv.lock`. Without uv, create
a Python 3.12 virtual environment and run `pip install -r requirements.txt`, then
drop the `uv run` prefix below.

## Run

Use one terminal for each program.

```sh
uv run python -m cloud_service.main
uv run python -m robot.main              # registers as r1
ROBOT_ID=r2 uv run python -m robot.main  # optional second robot
uv run python -m user.main               # then type connect r1
```

The user program takes `list`, `connect ROBOT_ID`, `forward`, `stop`, `disconnect`
and `quit`. Stop any program with Ctrl+C. Readings keep printing while you type,
which can split your line on screen but doesn't change what is sent.

- One session runs at a time. A second user is told the cloud is busy.
- No NATS server runs until a robot is selected, and all three stop afterwards.
- The motors stop whenever a session ends, however it ends.
- A second robot with the same ID is refused, and a robot that stops sending
  heartbeats is removed.

| Variable | Used by | Default |
| --- | --- | --- |
| `CLOUD_BIND`, `CLOUD_PORT` | cloud | `127.0.0.1`, `8000` |
| `HEARTBEAT_TIMEOUT` | cloud | `6` seconds |
| `CLOUD_URL` | robot, user | `ws://127.0.0.1:8000` |
| `ROBOT_ID` | robot | `r1` |
| `HEARTBEAT_INTERVAL` | robot | `2` seconds |
| `SENSOR_INTERVAL` | robot | `1` second |
| `RECONNECT_DELAY` | robot | `2` seconds between attempts to reach the cloud |
| `KEEPALIVE` | all | `2` seconds between connection checks |
| `THRESHOLD` | cloud | `30`, readings from here up are `high` |
| `NATS_BIN` | all | `nats-server` |
| `NATS_LOG_DIR` | all | `logs`, one server log per role |
| `ROUTE_BIND` | all | `127.0.0.1`, where servers listen for each other |
| `PLAYER_HOST` | cloud | `127.0.0.1`, where the others find Player |

| NATS port | Player | Robot | User |
| --- | --- | --- | --- |
| Client | 14222 | 14223 | 14224 |
| Route, server to server | 16222 | 16223 | 16224 |
| Monitor | 18222 | 18223 | 18224 |

## Run with Docker

This is optional, and needs no Python or `nats-server` on your machine. Start the
cloud and a robot in one terminal.

```sh
docker compose up --build cloud robot
```

Then start the user in another, and type the same commands as before.

```sh
docker compose run --build --rm user
```

Run `docker compose down` when you're done. To run the tests or the benchmark in a
container, use one of these.

```sh
docker compose run --build --rm user python -m pytest
docker compose run --build --rm user python -m benchmarks.latency
```

The code is the same. Each program gets its own container and network address, so
only `CLOUD_URL`, `PLAYER_HOST` and the addresses to listen on change. They are set in
`compose.yaml`. No port is published to your machine. Traffic is neither encrypted nor
password protected, so keep it on a private network.

## When something breaks

Any failure ends the whole session, so a partial triangle never looks healthy. The
motors stop, every server is cleaned up, the user is told why, and `connect` works
again.

| What happens | How it is noticed |
| --- | --- |
| A server won't start, or a port is taken | It never answers with its own name |
| A server dies | Its parent process checks every second |
| A server freezes or loses a peer | Two failed checks in a row, about 2 to 4 seconds |
| Robot's sensor fails | Its error ends the session. A failed motor command stops the motors and is reported in `status` |
| Robot freezes or drops off the network | No heartbeat for 6 seconds |
| User freezes or drops off the network | Unanswered WebSocket pings |
| The cloud goes away | The connection closes. Robot keeps trying to reconnect |

`kill`, `docker stop` and closing the terminal clean up just like Ctrl+C. Two cases
are out of reach for the program itself.

- **`kill -9`** leaves its NATS server running, and the next `connect` reports that a
  port may be in use. Find the server with `pgrep -fl 'nats-server --name='` and stop
  it by PID.
- **A frozen Robot program** can't stop its own motors. A real robot needs a watchdog
  in the motor controller.

## Topics

Every topic starts with `robot/{robot_id}/`. Each program prints what it receives.

| Topic | From | To | Example |
| --- | --- | --- | --- |
| `sensor` | Robot | Player, User | `{"state": 25.5}` |
| `processed` | Player | User | `{"state": 25.5, "status": "normal"}` |
| `command` | User | Robot, Player | `{"command": "forward"}` or `{"command": "stop"}` |
| `status` | any | all, sender included | `{"source": "robot", "event": "executed", "command": "stop"}` |

- Only Robot acts on commands. Player just observes them.
- A command may carry an `id`, which Robot repeats in its status. Robot answers an
  unknown command with a `rejected` status and leaves the motors alone.
- Nobody publishes until all three servers know every subscriber, so the first
  reading arrives. After that delivery is at most once. A message lost to a dropped
  connection is not sent again, because replaying an old command could be dangerous.
- We assume `state` is a temperature in Celsius. The simulator repeats eight fixed
  values from 25.5 to 31.5.

## Benchmark

This times how long a command takes from User to Robot and back. Start the cloud and
a robot, disconnect any user, then run it in another terminal.

```sh
uv run python -m benchmarks.latency
```

| Result | 100 commands | 1000 commands |
| --- | --- | --- |
| Confirmed | 100 | 1000 |
| Timeouts | 0 | 0 |
| p50, the typical command | 0.33 ms | 0.30 ms |
| p95, at least as fast as this 95% of the time | 0.47 ms | 0.35 ms |
| Max, the slowest one | 0.49 ms | 0.42 ms |

Measured on an Apple M2 with macOS 26.6, Python 3.12.8 and nats-server 2.15.4, with
all three programs on that one computer. In eight runs of 100, p50 was between 0.32
and 0.38 ms.

- The clock starts just before User publishes `stop` and ends when Robot's `executed`
  status arrives. Both readings come from the same clock, in the same program.
- So this is a round trip that includes Robot carrying out the command. It is not the
  delay in one direction.
- Commands go one at a time, after 10 that aren't counted. Each has an ID, so a late
  answer can't count for the wrong command. After 2 seconds it counts as a timeout.
- There was no real network between the programs. Across computers, expect the
  network's own round trip on top. In three containers on the same Mac, p50 was 0.37
  to 0.40 ms.

`BENCH_COMMANDS` and `BENCH_TIMEOUT` change the number of commands and the timeout in
seconds. `ROBOT_ID` picks the robot.

## Check

```sh
uv run pytest -v
uv run ty check
```

Decisions live in pure functions, mostly in `core.py` and `protocol.py`, and are
tested with plain values in `test_behavior.py`. The other tests run the real
server and programs on the ports above, so close the demo before running them.

After changing dependencies with `uv add`, regenerate `requirements.txt`.

```sh
uv export --no-hashes --format requirements-txt -o requirements.txt
```
