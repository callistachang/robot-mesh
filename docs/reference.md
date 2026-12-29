# Reference

Details behind the [README](../README.md): the session protocol, settings,
ports and latency benchmark.

## Session protocol

The Cloud Service sets up and ends each session over WebSocket. Between `active`
and `disconnect`, the topics flow over NATS.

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

## Settings

| Environment variable | Default               | Read by                | Purpose                                                   |
| -------------------- | --------------------- | ---------------------- | --------------------------------------------------------- |
| `CLOUD_BIND`         | `127.0.0.1`           | Cloud Service          | Address it listens on                                     |
| `CLOUD_PORT`         | `8000`                | Cloud Service          | Port it listens on                                        |
| `CLOUD_URL`          | `ws://127.0.0.1:8000` | Robot, User, benchmark | Where to reach the Cloud Service                          |
| `ROBOT_ID`           | `r1`                  | Robot, benchmark       | The Robot's name, or the Robot to benchmark               |
| `THRESHOLD`          | `30`                  | Cloud Service          | Reading at which the Player's label becomes `high`        |
| `SENSOR_INTERVAL`    | `1` second            | Robot                  | Time between readings                                     |
| `HEARTBEAT_INTERVAL` | `2` seconds           | Robot                  | Time between heartbeats                                   |
| `HEARTBEAT_TIMEOUT`  | `6` seconds           | Cloud Service          | Time without a heartbeat before a Robot is removed        |
| `KEEPALIVE`          | `2` seconds           | All programs           | Time between WebSocket pings, and the wait for each reply |
| `RECONNECT_DELAY`    | `2` seconds           | Robot                  | Wait before trying the Cloud Service again                |
| `NATS_LOG_DIR`       | `logs`                | All programs           | Folder for the NATS server logs                           |
| `ROUTE_BIND`         | `127.0.0.1`           | All programs           | Address each NATS server accepts other servers on         |
| `PLAYER_HOST`        | `127.0.0.1`           | Cloud Service          | Address the Robot and User use to reach the Player        |
| `BENCH_COMMANDS`     | `100`                 | Benchmark              | Number of commands to time                                |

Docker containers don't see variables set in your shell. Set them under
`environment` in `compose.yaml` instead.

## Ports

These are the first session's ports, set in `common/mesh.py`. Each session
running alongside it uses the next free set, 10 higher.

| NATS port                               | Player | Robot | User  |
| --------------------------------------- | ------ | ----- | ----- |
| Client (program to its own NATS server) | 14222  | 14223 | 14224 |
| Route (NATS server to NATS server)      | 16222  | 16223 | 16224 |
| Monitor (health checks over HTTP)       | 18222  | 18223 | 18224 |

## Latency benchmark

With a Cloud Service and Robot running and no User connected:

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
