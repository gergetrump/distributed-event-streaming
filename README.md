# Distributed Event Streaming Platform

A Kafka-inspired event streaming platform built from scratch
in modern C++, exploring persistent storage, distributed
systems and low-latency event processing.

## Status

The broker answers Kafka `ApiVersions` requests (v0–4) over TCP.
Topic discovery, publishing, fetching and storage are still planned. See the
[V1 architecture](docs/architecture.md).

## Build and test

Requires Linux, CMake 3.25 or newer and a C++23 compiler. CMake downloads
standalone Asio and GoogleTest during configuration. The integration tests
use pytest with Python 3.10 or newer. If your Python installation lacks
`ensurepip`, use `uv venv --seed .venv` for the first step.

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r tests/integration/requirements.txt
cmake -S . -B build -DBUILD_TESTING=ON -DPython3_EXECUTABLE="$PWD/.venv/bin/python"
cmake --build build
ctest --test-dir build --output-on-failure
```

Add `-L unit` or `-L integration` to the CTest command to run one suite.
To build only the broker, skip the Python setup and configure with
`cmake -S . -B build -DBUILD_TESTING=OFF`.

## Try it locally

Run `./build/broker` in one terminal. In another, send an `ApiVersions`
v0 request with correlation ID 1.

```sh
echo '0000000a 0012 0000 00000001 ffff' | xxd -r -p | nc -N 127.0.0.1 9092 | xxd -p
# 0000001000000001000000000001001200000004
```

The reply repeats the correlation ID and lists one API, `ApiVersions`
(key 18), with versions 0 through 4.

For transport tests, start the broker with `--framed-echo` for length-prefixed
messages or `--raw-echo` for plain text.

| Option | Default | Meaning |
|---|---:|---|
| `--port` | 9092 | Loopback port. Use 0 to choose a free port. |
| `--max-connections` | 128 | Maximum active clients |
| `--max-frame-bytes` | 1048576 | Maximum payload size |
| `--queue-depth` | 32 | Maximum requests submitted to the worker at once |
| `--timeout-ms` | 30000 | Deadline per header read, body read or write |

## Roadmap

- [ ] V1 — Single-node streaming broker
- [ ] V1.1 — Performance benchmarking
- [ ] V2 — Distributed streaming and fault tolerance
- [ ] V3 — Financial market data processing
