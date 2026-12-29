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

## Running locally

You need macOS or Linux (on Windows, use Docker or WSL 2),
[uv](https://docs.astral.sh/uv/), and
[nats-server](https://github.com/nats-io/nats-server/releases) on your `PATH`
(macOS: `brew install nats-server`).

```sh
uv sync
uv run nats-server -v
```

With pip, run `pip install -r requirements.txt` in a Python 3.12 virtual
environment and omit `uv run` from the commands below.

Then run each program in a separate terminal, in this order:

```sh
# Terminal 1: Cloud Service
uv run python -m cloud_service.main

# Terminal 2: Robot
uv run python -m robot.main

# Terminal 3: User, after `r1 registered` appears in terminal 1
uv run python -m user.main
```

The CLI's commands are `list`, `connect ROBOT_ID`, `forward`, `stop`,
`disconnect` and `quit`. Press Ctrl+C to stop a program.

To add a second Robot, which another User can drive at the same time:

```sh
# Terminal 4: second Robot
ROBOT_ID=r2 uv run python -m robot.main

# Terminal 5: second User, then type `connect r2`
uv run python -m user.main
```

### Docker

Each program runs in its own container, and no ports are published to the host.

```sh
# Terminal 1: Cloud Service and Robot
docker compose up --build cloud robot

# Terminal 2: User, after `r1 registered` appears in terminal 1
docker compose run --build --rm user

# Cleanup, after exiting the CLI
docker compose down
```

## Example session

One session, seen from all three terminals. The User connects to `r1`, drives it,
stops it and disconnects. The CLI's startup message, `joined` status messages and
most readings are omitted.

**Terminal 3: User.** Lines starting with `>` are typed commands. The output is
tidied here. In the real CLI, replies and readings also print after the `>`
prompt, even while you type.

```text
> list
r1 available
> connect r1
[user] linked to both peers
Connected to r1. All three servers are linked.
[user] robot/r1/sensor {"state": 25.5}
[user] robot/r1/processed {"state": 25.5, "status": "normal"}
> forward
[user] robot/r1/status {"source": "robot", "event": "executed", "command": "forward"}
[user] robot/r1/sensor {"state": 31.5}
[user] robot/r1/processed {"state": 31.5, "status": "high"}
> stop
[user] robot/r1/status {"source": "robot", "event": "executed", "command": "stop"}
> disconnect
Session over, user disconnected.
> quit
```

**Terminal 2: Robot.** It receives each command, sets its motors and reports back.

```text
[robot] r1 registered with ws://127.0.0.1:8000
[robot] linked to both peers
[robot] robot/r1/command {"command": "forward"}
[robot] motors at 1.0
[robot] robot/r1/status {"source": "robot", "event": "executed", "command": "forward"}
[robot] robot/r1/command {"command": "stop"}
[robot] motors at 0.0
[robot] robot/r1/status {"source": "robot", "event": "executed", "command": "stop"}
[robot] session over, motors stopped
```

**Terminal 1: Cloud Service.** `[cloud]` lines manage the session, and `[player]`
lines are the messages the Player receives.

```text
[cloud] listening on ws://127.0.0.1:8000
[cloud] r1 registered
[cloud] session 09d5caf8 starting with r1
[cloud] session 09d5caf8 active, all three servers are linked
[player] robot/r1/sensor {"state": 25.5}
[player] robot/r1/command {"command": "forward"}
[player] robot/r1/status {"source": "robot", "event": "executed", "command": "forward"}
[player] robot/r1/sensor {"state": 31.5}
[player] robot/r1/command {"command": "stop"}
[player] robot/r1/status {"source": "robot", "event": "executed", "command": "stop"}
[cloud] session 09d5caf8 over, user disconnected
```

## How it works

The Cloud Service sets up each session over WebSockets. After that, the Robot,
User and Player communicate through their own
[NATS](https://docs.nats.io/concepts/what-is-nats) servers. NATS servers link
directly to each other, so the mesh needs no message-forwarding code. Each
session has its own Player, which runs inside the Cloud Service process.

```mermaid
flowchart LR
    subgraph Robot["Robot"]
        direction TB
        R[Robot simulator] --- NR[NATS server]
    end
    subgraph Cloud["Cloud Service"]
        direction TB
        C[Session management] --- P[Player] --- NP[NATS server]
    end
    subgraph User["User PC"]
        direction TB
        U[CLI] --- NU[NATS server]
    end
    Robot -. WebSocket .-> Cloud
    Robot <== NATS ==> Cloud
    User -. WebSocket .-> Cloud
    Cloud <== NATS ==> User
    Robot <== NATS ==> User
```

A session goes through these steps:

1. The Robot registers when it starts, then sends a heartbeat every 2 seconds.
2. The User runs `list` to see the robots and `connect r1` to select one.
3. The Cloud Service starts the Player's NATS server, then tells the Robot and
   User to start theirs and connect to it. NATS links the Robot and User to
   each other.
4. Publishing starts once the Robot, Player and User servers are linked, so the
   first reading isn't lost.
5. `disconnect` ends the session. The Robot and User shut down their NATS
   servers, then the Cloud Service stops the Player and its server.

### Topics

During a session, the peers exchange JSON messages on four topics:

| Topic                        | Publisher | Subscribers                     | Example                                                       |
| ---------------------------- | --------- | ------------------------------- | ------------------------------------------------------------- |
| `robot/{robot_id}/sensor`    | Robot     | Player, User                    | `{"state": 25.5}`                                             |
| `robot/{robot_id}/processed` | Player    | User                            | `{"state": 25.5, "status": "normal"}`                         |
| `robot/{robot_id}/command`   | User      | Robot, Player                   | `{"command": "stop"}`                                         |
| `robot/{robot_id}/status`    | Any peer  | All peers, including the sender | `{"source": "robot", "event": "executed", "command": "stop"}` |

The Robot simulator loops through eight readings. The Player labels those below
30 `normal` and all others `high`. The Robot executes commands through a
JetBot-style Python API, while the Player only logs them.

### Failure handling

| Failure                        | Result                                          |
| ------------------------------ | ----------------------------------------------- |
| Robot not found                | The User sees an error and can try again        |
| Robot already in a session     | The User is told that it's busy                 |
| Duplicate robot ID             | The second Robot is refused and exits           |
| Player fails to start          | The session ends and the User sees the reason   |
| Connection or NATS server lost | The session ends and the Robot stops its motors |
| No heartbeat for 6 seconds     | The Robot is removed from the list              |

## Design decisions and assumptions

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
- Traffic has no authentication or encryption. Everything listens on `127.0.0.1`
  by default, and other bind addresses are only safe on a trusted network.

## Tests

Stop any Cloud Service, Robot and User running locally first, because the tests
use the same ports.

```sh
uv run pytest
uv run ty check
```

The tests run real NATS servers and cover the mesh connections, message delivery,
disconnects and failures. In the latency benchmark, a command and its reply took
a median of 0.30 ms over 1,000 commands on an Apple M2 Mac.

## Reference

See [docs/reference.md](docs/reference.md) for the
[session protocol](docs/reference.md#session-protocol),
[settings](docs/reference.md#settings), [ports](docs/reference.md#ports) and
[latency benchmark](docs/reference.md#latency-benchmark).
