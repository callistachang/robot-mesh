# Robot, Cloud and User mesh

Work in progress. So far the project can start, check and stop one local
`nats-server` from Python (`common/mesh.py`).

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
