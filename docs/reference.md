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

`THRESHOLD` is the reading at which the Player's label changes from `normal` to
`high`.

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
