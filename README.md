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

Use one terminal for each program and start the cloud first.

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
| `THRESHOLD` | cloud | `30`, readings from here up are `high` |
| `NATS_BIN` | all | `nats-server` |
| `NATS_LOG_DIR` | all | `logs`, one server log per role |
| `PORT_OFFSET` | all, same value | `0`, added to every NATS port |
| `ROUTE_BIND` | all | `127.0.0.1`, where servers listen for each other |
| `PLAYER_HOST` | cloud | `127.0.0.1`, where the others find Player |

| NATS port | Player | Robot | User |
| --- | --- | --- | --- |
| Client | 14222 | 14223 | 14224 |
| Route, server to server | 16222 | 16223 | 16224 |
| Monitor | 18222 | 18223 | 18224 |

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

## Check

```sh
uv run pytest -v
uv run ty check
```

Decisions live in pure functions (`core.py`, `protocol.py`, `topology.py`, `topics.py`) and are
tested with plain values in `test_behavior.py`. The other tests run the real
server and programs on free loopback ports.

After changing dependencies with `uv add`, regenerate `requirements.txt`.

```sh
uv export --no-hashes --format requirements-txt -o requirements.txt
```
