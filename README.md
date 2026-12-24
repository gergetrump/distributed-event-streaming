# Distributed Event Streaming Platform

A Kafka-inspired event streaming platform built from scratch
in modern C++, exploring persistent storage, distributed
systems and low-latency event processing.

## Status

Early development. See the [proposed V1 architecture](docs/architecture.md).

## Build and test

Requires CMake 3.25 or newer and a C++23 compiler.

```sh
cmake -S . -B build
cmake --build build
ctest --test-dir build --output-on-failure
```

The smoke test runs the broker and checks that it exits successfully within five seconds.

## Roadmap

- [ ] V1 — Single-node streaming broker
- [ ] V1.1 — Performance benchmarking
- [ ] V2 — Distributed streaming and fault tolerance
- [ ] V3 — Financial market data processing
