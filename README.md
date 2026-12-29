# Robot, Cloud and User mesh

Pick a simulated robot from the CLI, watch its sensor and drive it. The cloud
starts a Player when you connect. Robot, User and Player each run a NATS server.
The three servers link directly, so commands and readings travel between peers.

## 1. Run locally

Use macOS or Linux with [uv](https://docs.astral.sh/uv/) and
[nats-server](https://github.com/nats-io/nats-server/releases) on your PATH.
On macOS, `brew install nats-server` installs the server. The `nats` CLI is separate.
For a container-only setup, use [Docker](#docker).

```sh
uv sync
uv run nats-server -v
```

Without uv, use a Python 3.12 virtual environment, run
`pip install -r requirements.txt` and omit `uv run` below.

Run these in separate terminals. Wait until the cloud logs `r1 registered`.

```sh
uv run python -m cloud_service.main
uv run python -m robot.main
uv run python -m user.main
```

### Docker

```sh
docker compose up --build cloud robot   # terminal 1, wait for r1 registered
docker compose run --build --rm user    # terminal 2
docker compose down                     # after the demo
```

Each program gets its own container. Compose publishes no ports to the host.

## 2. Demo

In the user terminal, try the following commands. The excerpt omits join
announcements and repeated readings. The first reading can arrive before the
connection notice because they take different paths.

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

Robot logs the motor speed changing from `1.0` to `0.0`. Player logs the same
commands and readings. Sensor output continues while you type. Ctrl+C stops a
program. To register another robot, run `ROBOT_ID=r2 uv run python -m robot.main`.

## 3. Architecture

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
        U[CLI] --- NU[NATS server]
    end
    R -. WebSocket .-> C
    U -. WebSocket .-> C
    NP <==> NR
    NP <==> NU
    NR <==> NU
```

WebSockets carry registration, heartbeats, discovery and session control. The
cloud starts Player's broker on selection, following section 4.3 of the brief.
Robot and User dial that broker and NATS discovers the remaining direct route.

We chose NATS because its servers can link to each other directly. Robot and User
only need Player's address, and NATS connects them to each other. That is the
triangle the brief asks for, with no code of ours to forward messages. It is also
one small program with nothing else to install or configure.

```mermaid
sequenceDiagram
    participant R as Robot
    participant C as Cloud and Player
    participant U as User
    R->>C: register, then periodic heartbeats
    U->>C: connect r1
    Note over C: Start Player broker
    C->>R: start with Player address
    C->>U: start with Player address
    Note over R,U: Start brokers and wait for peer subscriptions
    R->>C: ready
    U->>C: ready
    C->>R: active
    C->>U: active
    Note over R,U: Publish through local NATS servers
    U->>C: disconnect
    C->>R: stop
    C->>U: stop
    R->>C: stopped
    U->>C: stopped
    C->>U: disconnected
```

Each broker's `/routez?subs=1` must show both peers and their subscriptions
before publishing starts. This prevents losing the first reading while routes
form.

Every topic uses the prefix `robot/{robot_id}/`. Each subscriber logs its messages.

| Topic | Publisher | Subscribers | Example |
| --- | --- | --- | --- |
| `sensor` | Robot | Player, User | `{"state": 25.5}` |
| `processed` | Player | User | `{"state": 25.5, "status": "normal"}` |
| `command` | User | Robot, Player | `{"command": "stop"}` |
| `status` | Any | All, including sender | `{"source": "robot", "event": "executed", "command": "stop"}` |

The simulator cycles through eight temperatures in Celsius, one per second.
Player labels values at or above 30 as `high`. It observes commands as requested
in section 6.3. Only Robot executes them. An optional command `id` is echoed in
the status response.

## 4. Verification

Close the demo before running tests because they use the same local ports.

```sh
uv run pytest
uv run ty check
# Or in Docker
docker compose run --build --rm user python -m pytest
```

The tests inspect real broker routes, compare 200 readings at both subscribers,
check the processed payloads and exercise startup, disconnection, hardware faults
and broker failures.

### Latency

Start the cloud and robot, wait for registration and disconnect any user.
The benchmark joins as User.

```sh
uv run python -m benchmarks.latency
BENCH_COMMANDS=1000 uv run python -m benchmarks.latency
```

One clock measures each `stop` from publication to the matching `executed`
status, including simulated motor execution. Commands run one at a time after
ten warm-ups. Percentiles include only confirmed commands. Timeouts are counted
separately. These are round trips on one computer.

Example runs on an Apple M2 with macOS, Python 3.12.8 and NATS Server 2.15.4,
with the cloud and robot logs redirected to files.

| Commands | Confirmed | Timeouts | Median | p95 | Max |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 100 | 0 | 0.32 ms | 0.46 ms | 0.70 ms |
| 1,000 | 1,000 | 0 | 0.30 ms | 0.40 ms | 0.64 ms |

## 5. Limits and failure handling

- **One session at a time.** Multiple robots can register. During a session,
  `list` shows the selected robot as `busy` and the others as `unavailable`.
- **Trusted local demo.** Native listeners default to loopback. WebSocket and
  NATS traffic have no authentication or encryption. Use a trusted network.
- **Live delivery.** Core NATS delivers at most once. Nothing replays a missed
  command. A reported subscriber overflow ends the session. Without a reply,
  the operator cannot tell whether a command ran.
- **Failures.** Missing heartbeats remove a robot. Lost connections, lost broker
  routes and sensor failures end the session. Each program stops its own broker.
  If a cable between two brokers is pulled, NATS can take over a minute to notice.
  Robot retries registration after a cloud restart. A forced kill with
  `kill -9` can leave a broker running. Check `pgrep -fl 'nats-server --name='`
  if a port stays occupied.
- **Motors.** Any motor or sensor error ends the session, and Robot calls `stop`
  however a session ends. The simulator can't show whether real motors obeyed, and a
  frozen program can't stop them. Real hardware needs its own watchdog.

### Assumptions

Where the brief leaves something open, a comment starting with `Assumption:` explains our
choice, next to the code it affects. This lists them all.

```sh
grep -rn -A 4 "Assumption:" --include="*.py" cloud_service common robot user
```

The brief also asks this README to cover "five referenced points" without listing them, so
we chose the five sections above.

### Settings

| Environment variable | Default |
| --- | --- |
| `CLOUD_BIND`, `CLOUD_PORT` | `127.0.0.1`, `8000` |
| `CLOUD_URL`, `ROBOT_ID` | `ws://127.0.0.1:8000`, `r1` |
| `THRESHOLD`, `SENSOR_INTERVAL` | `30`, `1` second |
| `HEARTBEAT_INTERVAL`, `HEARTBEAT_TIMEOUT` | `2`, `6` seconds |
| `KEEPALIVE`, `RECONNECT_DELAY` | `2` seconds each |
| `NATS_LOG_DIR` | `logs` |
| `ROUTE_BIND`, `PLAYER_HOST` | `127.0.0.1` for both |
| `BENCH_COMMANDS` | `100` |

| NATS port | Player | Robot | User |
| --- | --- | --- | --- |
| Client | 14222 | 14223 | 14224 |
| Route | 16222 | 16223 | 16224 |
| Monitor | 18222 | 18223 | 18224 |
