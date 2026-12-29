# Robot, Cloud and User mesh

An operator picks a robot, watches its sensor and drives it. Picking a robot starts
three NATS servers, one each for the robot, the user and a cloud-side Player. They link
up in a triangle, and readings and commands travel directly between them.

1. [Setup](#1-setup)
2. [Demo](#2-demo)
3. [Architecture](#3-architecture)
4. [Verification](#4-verification)
5. [Assumptions and limitations](#5-assumptions-and-limitations)

## 1. Setup

You need [uv](https://docs.astral.sh/uv/) and `nats-server`, tested with v2.15.4.
Install the server with `brew install nats-server` or from the
[NATS releases](https://github.com/nats-io/nats-server/releases). The `nats` CLI is a
different program.

```sh
uv sync
uv run nats-server -v
```

Without uv, create a Python 3.12 virtual environment, run
`pip install -r requirements.txt`, and drop the `uv run` prefix below. To use only
Docker, skip to [Docker](#docker).

## 2. Demo

Use one terminal for each program.

```sh
uv run python -m cloud_service.main   # terminal 1
uv run python -m robot.main           # terminal 2, registers as r1
uv run python -m user.main            # terminal 3
```

In terminal 3, type `list`, `connect r1`, `forward`, `stop`, `disconnect` and `quit`.
You should see this, with new readings every second. Each program also announces that it
`joined`, which is left out here.

```text
> list
r1 available
> connect r1
[user] linked to both peers
[user] robot/r1/sensor {"state": 25.5}
Connected to r1. All three servers are linked.
[user] robot/r1/processed {"state": 25.5, "status": "normal"}
> forward
[user] robot/r1/status {"source": "robot", "event": "executed", "command": "forward"}
> stop
[user] robot/r1/status {"source": "robot", "event": "executed", "command": "stop"}
> disconnect
Session over, user disconnected.
```

The robot's terminal shows the simulated motors obeying, and the cloud's shows Player
receiving the same readings and commands.

```text
[robot] robot/r1/command {"command": "forward"}
[robot] motors at 1.0
```

Stop any program with Ctrl+C. Readings keep printing while you type, which can split
your line on screen but doesn't change what is sent. For a second robot, run
`ROBOT_ID=r2 uv run python -m robot.main`.

### Docker

This needs no Python or `nats-server` on your machine.

```sh
docker compose up --build cloud robot   # terminal 1
docker compose run --build --rm user    # terminal 2, then type the same commands
docker compose down                     # when you're done
```

The code is the same. Each program gets its own container and network address, and
`compose.yaml` sets the addresses. No port is published to your machine.

## 3. Architecture

### Who talks to whom

```mermaid
flowchart TB
    subgraph Cloud["Cloud program"]
        C[Cloud service] --- P[Player]
        P --- NP[NATS server]
    end
    subgraph Robot["Robot program"]
        R[JetBot simulator] --- NR[NATS server]
    end
    subgraph User["User program"]
        U[Command line] --- NU[NATS server]
    end
    R -. WebSocket .-> C
    U -. WebSocket .-> C
    NP <==> NR
    NP <==> NU
    NR <==> NU
```

- **Dashed lines are control.** Registration, heartbeats, listing, connecting and
  "start or stop your server" go to the cloud as small JSON messages over WebSocket.
- **Thick lines are data.** The cloud service never forwards a reading or a command.

### What happens on `connect r1`

```mermaid
sequenceDiagram
    participant R as Robot
    participant C as Cloud and Player
    participant U as User
    R->>C: register r1, then a heartbeat every 2 s
    U->>C: connect r1
    Note over C: start Player's NATS server
    C->>R: start, with Player's address
    C->>U: start, with Player's address
    Note over R,U: Each starts its own server and dials Player.<br/>NATS shares addresses, so Robot and User link up too.
    R->>C: ready
    U->>C: ready
    C->>R: active
    Note over R: refuse earlier commands,<br/>check that the motors stop
    R->>C: accepting
    C->>U: active
    Note over R,U: Readings and commands flow over NATS.
    U->>C: disconnect
    C->>R: stop
    C->>U: stop
    R->>C: stopped
    U->>C: stopped
    C->>U: disconnected
```

"Ready" means more than linked. NATS drops a message that no server is known to want,
so each side waits until its own server knows what the other two subscribe to. That is
why the first reading isn't lost.

### When the robot may move

Robot's subscriptions work before the session is active, so it decides for itself when a
`forward` counts.

- **Not before the session is active.** An earlier `forward` is answered with `rejected`,
  even if it was still waiting in Robot's queue at that moment. It is never saved for later.
- **Not once the session is ending.** From the moment Robot is told to stop, loses the
  cloud or notices a failure, it ignores commands and stops the motors itself.
- **The user is told last.** Commands and control messages take different paths, so the
  cloud waits for Robot's `accepting` before it says "Connected". A command sent right
  after that is accepted.
- **`stop` is also obeyed before the session is active.**

### How a command reaches the motors

1. `user/main.py` reads `forward` and publishes it to the user's own NATS server.
2. That server passes it straight to the robot's server, and to Player's.
3. `robot/core.py` checks the command, and `robot/main.py` calls the simulator.
4. The robot publishes `executed` on the status topic, and all three see it. This means
   that the call to the motors returned without an error.

### Where things are

| Path | What it does |
| --- | --- |
| `cloud_service/main.py` | Registers robots, answers users, runs one session |
| `cloud_service/session.py` | One session, from `connect` until every server is gone |
| `cloud_service/player.py` | Classifies readings |
| `robot/main.py`, `robot/simulator.py` | The robot's side, and the fake JetBot |
| `user/main.py` | The command line |
| `common/mesh.py` | Starts, checks and stops one NATS server |
| `common/channel.py` | Publishes and subscribes through that server |
| `common/member.py` | The part of a session that Robot and User share |
| `*/core.py`, `common/protocol.py` | Rules and message formats, as pure functions |

### Topics

Every topic starts with `robot/{robot_id}/`. Each program prints what it receives.

| Topic | From | To | Example |
| --- | --- | --- | --- |
| `sensor` | Robot | Player, User | `{"state": 25.5}` |
| `processed` | Player | User | `{"state": 25.5, "status": "normal"}` |
| `command` | User | Robot, Player | `{"command": "forward"}` or `{"command": "stop"}` |
| `status` | any | all, sender included | `{"source": "robot", "event": "executed", "command": "stop"}` |

A command may carry an `id`, which the robot repeats in its status. It answers an
unknown or untimely command with `rejected`, and a motor failure with `failed`.

### Why it is built this way

- **NATS** links servers into a mesh by itself, and is one small program to run.
- **A WebSocket for control** works before any NATS server exists.
- **Each program owns its server.** Only a parent can reliably stop and clean up a child
  process, so the cloud asks and each program stops its own.
- **Player is part of the cloud program.** The brief allows a component or a process,
  and classifying a number needs no process of its own. Its NATS server is separate.
- **No lost message is sent again.** NATS delivers each message at most once, and
  replaying an old `forward` could be dangerous. The robot answers the commands it
  handles, so no answer means that a command may not have been carried out.

### When something breaks

A lost server or program, or an error while handling a message, ends the whole session,
so a partial triangle never looks healthy. Robot orders its motors to stop, each program
stops its own server, the user is told why, and `connect` works again.

| What happens | How it is noticed |
| --- | --- |
| A server won't start, or a port is taken | It never answers with its own name |
| A server dies | Its parent checks every second |
| A server freezes or loses a peer | Two failed checks in a row, about 2 to 4 seconds |
| A link between two servers goes silent, as when a cable is pulled | The servers ping each other every second, so within about 5 seconds |
| The robot's sensor fails, or a message can't be handled | The error ends the session |
| The robot freezes or drops off the network | No heartbeat for 6 seconds |
| The user freezes or drops off the network | Unanswered pings, within about 6 seconds |
| The cloud goes away | The connection closes, and the robot keeps trying to reconnect |

Motors are the exception, because what matters is whether they stopped.

| What fails | What happens |
| --- | --- |
| `forward`, but the motors then stop | The user sees `failed`, and the session goes on |
| `stop`, or stopping after a failed `forward` | The user sees `failed`, Robot ignores further commands, and the session ends |
| Stopping at the end of a session | The servers are still cleaned up, and the reason the user sees adds `motors may still be running` |

Robot tries to stop the motors at the start of every session, and won't begin one if
that fails. The first failure is always named first, and later ones are added to it.

`kill`, `docker stop` and closing the terminal clean up just like Ctrl+C.

## 4. Verification

### Tests

Close the demo first, because the tests use the same NATS ports.

```sh
uv run pytest
uv run ty check
```

`test_behavior.py` tests the rules with plain values. The other files use real NATS
servers, sockets and programs. They cover two robots racing for one ID, two users racing
for one robot, 200 numbered readings reaching both receivers in order, servers killed
and frozen in the middle of a session, a cloud restart, and motors stopping in each case.
They also cover commands sent too early or too late, motors that fail or refuse to stop,
and reports from a connection that isn't part of the session.

In Docker, run `docker compose run --build --rm user python -m pytest`.

### Benchmark

This times a command from User to Robot and back. Start the cloud and a robot,
disconnect any user, and run this in another terminal.

```sh
uv run python -m benchmarks.latency
```

| Result | 100 commands | 1000 commands |
| --- | --- | --- |
| Confirmed | 100 | 1000 |
| Timeouts | 0 | 0 |
| p50, the typical command | 0.33 ms | 0.30 ms |
| p95, 95% were at least this fast | 0.44 ms | 0.36 ms |
| Slowest | 0.47 ms | 0.51 ms |

Measured on an Apple M2 with macOS 26.6, Python 3.12.8 and nats-server 2.15.4, with all
three programs on that computer. In eight runs of 100, p50 was between 0.32 and 0.38 ms.
In three containers on the same computer, four runs gave 0.37 to 0.44 ms.

- The clock starts just before User publishes `stop` and ends when Robot's `executed`
  status arrives. It is a round trip, measured with one clock, and includes carrying out
  the command.
- Commands go one at a time, after 10 that aren't counted. IDs keep a late answer from
  counting for the wrong command.
- No real network was involved. Across computers, expect its round trip on top.

## 5. Assumptions and limitations

### Assumptions

The brief leaves these open.

- **Player starts when a user connects,** as section 4.3 says, not when the robot starts,
  as the overview suggests. An idle robot costs nothing but a WebSocket.
- **Player also receives commands.** Section 6.3 asks for it, although the topic table
  lists only the robot. Player just observes them.
- **The three servers link directly to each other.** That is how we read "all three
  pub/sub servers connect to form a triangular network mesh".
- **"Every message" means every message while connected.** Each subscriber gets its own
  copy. Nothing is stored for one that is away, or sent again to one that missed it.
- **`state` is a temperature in Celsius,** and 30 or more is `high`. The simulator
  repeats eight fixed values from 25.5 to 31.5.
- **The five README points** that the brief mentions are not listed in it. We chose the
  five sections above.

### Limitations

- **One session at a time,** across all robots. Any number can register, and a second
  user is told to try later. Meanwhile `list` shows the robot in use as `busy` and the
  others as `unavailable`. For more, the cloud would hand out ports for each session
  and keep sessions by robot ID.
- **No passwords or encryption.** Everything listens only on this computer by default.
  Before using a real network, add TLS and credentials to both the WebSocket and NATS.
- **Not tested on several physical computers,** only on one and in separate containers.
- **`kill -9` leaves that program's NATS server running.** The next `connect` then says a
  port may be in use. Find it with `pgrep -fl 'nats-server --name='` and stop it by PID.
- **Software can't guarantee that the motors stop.** Robot knows that its `stop` call
  returned, not that the wheels stand still. It can't do anything if the motor controller
  is broken or the program itself is frozen or killed with `kill -9`. "Robot connection
  lost" says nothing about the motors either. A real robot needs a watchdog in the motor
  controller and a physical emergency stop.

## Settings

All are environment variables, and all are optional.

| Variable | Used by | Default |
| --- | --- | --- |
| `CLOUD_BIND`, `CLOUD_PORT` | cloud | `127.0.0.1`, `8000` |
| `CLOUD_URL` | robot, user, benchmark | `ws://127.0.0.1:8000` |
| `ROBOT_ID` | robot, benchmark | `r1` |
| `THRESHOLD` | cloud | `30`, readings from here up are `high` |
| `SENSOR_INTERVAL` | robot | `1` second |
| `HEARTBEAT_INTERVAL` | robot | `2` seconds |
| `HEARTBEAT_TIMEOUT` | cloud | `6` seconds |
| `KEEPALIVE` | all | `2` seconds between connection checks |
| `RECONNECT_DELAY` | robot | `2` seconds between attempts to reach the cloud |
| `NATS_BIN` | all | `nats-server` |
| `NATS_LOG_DIR` | all | `logs`, one server log per role |
| `ROUTE_BIND` | all | `127.0.0.1`, where servers listen for each other |
| `PLAYER_HOST` | cloud | `127.0.0.1`, where the others find Player |
| `BENCH_COMMANDS`, `BENCH_TIMEOUT` | benchmark | `100`, `2` seconds |

| NATS port | Player | Robot | User |
| --- | --- | --- | --- |
| Client | 14222 | 14223 | 14224 |
| Route, server to server | 16222 | 16223 | 16224 |
| Monitor | 18222 | 18223 | 18224 |

After changing dependencies with `uv add`, regenerate `requirements.txt` with
`uv export --no-hashes --format requirements-txt -o requirements.txt`.
