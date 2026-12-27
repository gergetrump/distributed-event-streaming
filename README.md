# Distributed Event Streaming Platform

A Kafka-inspired event streaming platform built from scratch
in modern C++, exploring persistent storage, distributed
systems and low-latency event processing.

## Status

The broker supports Kafka `ApiVersions` (v0–4) and `Metadata` (v7).
Clients can discover topics and partitions. Each partition has an in-memory
log. The protocol library validates uncompressed Kafka v2 record batches.
Kafka `Produce`, `Fetch` and disk persistence are still planned.
See the [V1 architecture](docs/architecture.md).

## Build and test

Requires Linux, CMake 3.25 or newer and a C++23 compiler. CMake downloads
standalone Asio, Google CRC32C and GoogleTest during configuration.
The integration tests use pytest with Python 3.10 or newer. If Python lacks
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

Start the broker with two topics. Each has one partition (0) led by broker 1.

```sh
./build/broker --topic prices --topic trades
```

In another terminal, run `kcat -b 127.0.0.1:9092 -L` to list the topics
if you have kcat installed. You can also send an `ApiVersions` v0 request directly.

```sh
echo '0000000a 0012 0000 00000001 ffff' | xxd -r -p | nc -N 127.0.0.1 9092 | xxd -p
# 0000001600000001000000000002000300070007001200000004
```

The reply repeats correlation ID 1 and lists `Metadata` (key 3)
and `ApiVersions` (key 18).

For transport tests, start the broker with `--framed-echo` for length-prefixed
messages or `--raw-echo` for plain text.

| Option | Default | Meaning |
|---|---:|---|
| `--port` | 9092 | Loopback port. Use 0 to choose a free port. |
| `--topic` | None | Topic to advertise at startup. Repeat for more topics. |
| `--max-connections` | 128 | Maximum active clients |
| `--max-frame-bytes` | 1048576 | Maximum payload size |
| `--queue-depth` | 32 | Maximum requests submitted to the worker at once |
| `--timeout-ms` | 30000 | Deadline per header read, body read or write |

## Roadmap

- [ ] V1 — Single-node streaming broker
- [ ] V1.1 — Performance benchmarking
- [ ] V2 — Distributed streaming and fault tolerance
- [ ] V3 — Financial market data processing
