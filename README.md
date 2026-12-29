# robot-mesh

A peer-to-peer mesh between a simulated robot, its operator and the cloud.

The Robot publishes a sensor reading every second. A Player in the cloud labels
each one `normal` or `high`, and the User watches the readings and sends drive
commands from a CLI.

Each peer runs its own NATS server. The three servers form a full mesh, with a
direct, bidirectional connection between every pair:

```mermaid
flowchart TD
    P["Player (Cloud)"] <--> R["Robot"]
    P <--> U["User"]
    R <--> U
```

The User publishes commands to `robot/{robot_id}/command`, and both the Robot and
the Player subscribe to it. The Robot executes each command through a
JetBot-style Python API and publishes the result to `robot/{robot_id}/status`.
The Player only logs the command.

## Running locally

### Prerequisites

- macOS or Linux. On Windows, use Docker or WSL 2.
- [uv](https://docs.astral.sh/uv/)
- [nats-server](https://github.com/nats-io/nats-server/releases) on `PATH`
  (macOS: `brew install nats-server`)

### Installation

```sh
uv sync
uv run nats-server -v
```

With pip, run `pip install -r requirements.txt` in a Python 3.12 virtual
environment and omit `uv run` from the commands below.

### Usage

Run each program in a separate terminal, in this order.

```sh
# Terminal 1: Cloud Service
uv run python -m cloud_service.main

# Terminal 2: Robot
uv run python -m robot.main

# Terminal 3: User, after `r1 registered` appears in terminal 1
uv run python -m user.main
```

To add a second Robot, which another User can drive at the same time:

```sh
ROBOT_ID=r2 uv run python -m robot.main
```

Press Ctrl+C to stop a program.

### Docker

```sh
# Terminal 1: Cloud Service and Robot
docker compose up --build cloud robot

# Terminal 2: User, after `r1 registered` appears in terminal 1
docker compose run --build --rm user

# Cleanup, after exiting the CLI
docker compose down
```

Each program runs in its own container. No ports are published to the host.

## Example User CLI session

The User connects to robot `r1`, drives it, stops it and disconnects. Lines
starting with `>` are typed commands. `joined` status messages and repeated
readings are omitted.

```text
> list
r1 available
> connect r1
Connected to r1. All three servers are linked.
[user] robot/r1/sensor {"state": 25.5}
[user] robot/r1/processed {"state": 25.5, "status": "normal"}
> forward
[user] robot/r1/status {"source": "robot", "event": "executed", "command": "forward"}
> stop
[user] robot/r1/status {"source": "robot", "event": "executed", "command": "stop"}
> disconnect
Session over, user disconnected.
> quit
```

The Robot and the Cloud Service also log every message they receive in their own
terminals. The first reading can appear before the `Connected` line, because
readings arrive over NATS and the connection notice over WebSocket.

## Architecture

The Cloud Service sets up each session over WebSockets. After that, the Robot,
User and Player communicate through their own
[NATS](https://docs.nats.io/concepts/what-is-nats) servers. NATS servers link
directly to each other, so the mesh needs no message-forwarding code. Each
session has its own Player, which runs inside the Cloud Service process.

```mermaid
flowchart TB
    subgraph Cloud["Cloud Service"]
        C[Session management] --- P[Player]
        P --- NP[NATS server]
    end
    subgraph Robot["Robot"]
        R[Robot simulator] --- NR[NATS server]
    end
    subgraph User["User PC"]
        U[CLI] --- NU[NATS server]
    end
    R -. WebSocket .-> C
    U -. WebSocket .-> C
    NP <==> NR
    NP <==> NU
    NR <==> NU
```

### Session lifecycle

1. The Robot registers when it starts, then sends a heartbeat every 2 seconds.
2. The User runs `list` to see the robots and `connect r1` to select one.
3. The Cloud Service starts the Player's NATS server, then tells the Robot and
   User to start theirs and connect to it. NATS links the Robot and User to
   each other.
4. Publishing starts once the Robot, Player and User servers are linked, so the
   first reading isn't lost.
5. `disconnect` ends the session. The Robot and User shut down their NATS
   servers, then the Cloud Service stops the Player and its server.

```mermaid
sequenceDiagram
    participant R as Robot
    participant C as Cloud Service (Player)
    participant U as User
    R->>C: register
    R->>C: heartbeat (periodic)
    U->>C: connect
    Note over C: Player started
    C->>R: start
    C->>U: start
    Note over R,U: NATS mesh formed
    R->>C: ready
    U->>C: ready
    C->>R: active
    C->>U: active
    Note over R,U: Topics published over NATS
    U->>C: disconnect
    C->>R: stop
    C->>U: stop
    R->>C: stopped
    U->>C: stopped
    C->>U: disconnected
```

### Failure handling

| Failure                        | Result                                          |
| ------------------------------ | ----------------------------------------------- |
| Robot not found                | The User sees an error and can try again        |
| Robot already in a session     | The User is told that it's busy                 |
| Duplicate robot ID             | The second Robot is refused and exits           |
| Player fails to start          | The session ends and the User sees the reason   |
| Connection or NATS server lost | The session ends and the Robot stops its motors |
| No heartbeat for 6 seconds     | The Robot is removed from the list              |

### Topics

| Topic                        | Publisher | Subscribers                     | Example                                                       |
| ---------------------------- | --------- | ------------------------------- | ------------------------------------------------------------- |
| `robot/{robot_id}/sensor`    | Robot     | Player, User                    | `{"state": 25.5}`                                             |
| `robot/{robot_id}/command`   | User      | Robot, Player                   | `{"command": "stop"}`                                         |
| `robot/{robot_id}/processed` | Player    | User                            | `{"state": 25.5, "status": "normal"}`                         |
| `robot/{robot_id}/status`    | Any peer  | All peers, including the sender | `{"source": "robot", "event": "executed", "command": "stop"}` |

The simulator loops through eight readings. The Player labels readings
below 30 `normal` and all others `high`. `THRESHOLD` sets the cutoff.

## Tests and benchmarks

```sh
uv run pytest
uv run ty check
```

The tests run real NATS servers and cover the mesh connections, message delivery,
disconnects and failures.

The latency benchmark requires a running Cloud Service and Robot, with no User
connected:

```sh
uv run python -m benchmarks.latency
BENCH_COMMANDS=1000 uv run python -m benchmarks.latency
```

It measures the time from publishing a `stop` command to receiving the Robot's
`executed` status. Last run on 29 December 2026 on an Apple M2 Mac (Python
3.12.8, NATS Server 2.15.4), with no timeouts:

| Commands |  Median |     p95 |     Max |
| -------: | ------: | ------: | ------: |
|      100 | 0.36 ms | 0.42 ms | 0.44 ms |
|    1,000 | 0.30 ms | 0.37 ms | 0.56 ms |

## Design decisions and assumptions

Each one is marked with `Assumption:` in the code it affects.

- The Player starts when a user connects. Until then, nobody needs its output.
- The Player receives every command the Robot does, so its log is complete.
- WebSockets handle setup, because they work before any NATS server is running.
- `forward` drives until `stop` or the end of the session.
- Messages are never stored or replayed, because an old `forward` could be
  dangerous.
- If any part of a session fails, the whole session ends and the Robot stops its
  motors.
- Several sessions can run at once, but each Robot takes one User at a time, so
  two people can't give it conflicting commands.

Traffic has no authentication or encryption. Everything listens on `127.0.0.1`
by default, and other bind addresses are only safe on a trusted network.

## Settings

| Environment variable                      | Default                     |
| ----------------------------------------- | --------------------------- |
| `CLOUD_BIND`, `CLOUD_PORT`                | `127.0.0.1`, `8000`         |
| `CLOUD_URL`, `ROBOT_ID`                   | `ws://127.0.0.1:8000`, `r1` |
| `THRESHOLD`, `SENSOR_INTERVAL`            | `30`, `1` second            |
| `HEARTBEAT_INTERVAL`, `HEARTBEAT_TIMEOUT` | `2`, `6` seconds            |
| `KEEPALIVE`, `RECONNECT_DELAY`            | `2` seconds                 |
| `NATS_LOG_DIR`                            | `logs`                      |
| `ROUTE_BIND`, `PLAYER_HOST`               | `127.0.0.1`                 |
| `BENCH_COMMANDS`                          | `100`                       |

## Ports

These are the first session's ports, set in `common/mesh.py`. Each session
running alongside it uses the next free set, 10 higher.

| NATS port                               | Player | Robot | User  |
| --------------------------------------- | ------ | ----- | ----- |
| Client (program to its own NATS server) | 14222  | 14223 | 14224 |
| Route (NATS server to NATS server)      | 16222  | 16223 | 16224 |
| Monitor (health checks over HTTP)       | 18222  | 18223 | 18224 |
