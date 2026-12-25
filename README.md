# Distributed Event Streaming Platform

A Kafka-inspired event streaming platform built from scratch
in modern C++, exploring persistent storage, distributed
systems and low-latency event processing.

## Status

The server accepts concurrent TCP connections and echoes length-prefixed
frames. Kafka API handling and storage are still planned. See the
[V1 architecture](docs/architecture.md).

## Build and test

Requires Linux, CMake 3.25 or newer and a C++23 compiler. CMake downloads
standalone Asio 1.40.0 on the first build. The tests use Python 3.

```sh
cmake -S . -B build
cmake --build build
ctest --test-dir build --output-on-failure
```

## Try it locally

Run `./build/broker` in one terminal. In another, send a four-byte
big-endian length followed by five bytes of data.

```sh
printf '\000\000\000\005hello' | nc -N 127.0.0.1 9092 | od -An -tx1
# 00 00 00 05 68 65 6c 6c 6f
```

For plain text, start the broker with `--raw-echo` and connect with
`nc 127.0.0.1 9092`. Press Ctrl+C in the broker terminal to stop it.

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
