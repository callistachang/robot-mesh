# Robot, Cloud and User mesh

Work in progress. So far robots register with the cloud and users can list them.
The project can also start, check and stop one local `nats-server` from Python
(`common/mesh.py`). Nothing uses that yet, so no NATS server runs.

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
uv run python -m user.main               # then type list or quit
```

Stop any of them with Ctrl+C. A second robot with the same ID is refused, and a
robot that stops sending heartbeats is removed.

| Variable | Used by | Default |
| --- | --- | --- |
| `CLOUD_BIND`, `CLOUD_PORT` | cloud | `127.0.0.1`, `8000` |
| `HEARTBEAT_TIMEOUT` | cloud | `6` seconds |
| `CLOUD_URL` | robot, user | `ws://127.0.0.1:8000` |
| `ROBOT_ID` | robot | `r1` |
| `HEARTBEAT_INTERVAL` | robot | `2` seconds |

## Check

```sh
uv run pytest -v
uv run ty check
```

The tests launch the real server on free loopback ports. Add `-s` to see its log.

After changing dependencies with `uv add`, regenerate `requirements.txt`.

```sh
uv export --no-hashes --format requirements-txt -o requirements.txt
```
