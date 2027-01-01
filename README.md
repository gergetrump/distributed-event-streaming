# Distributed Event Streaming Platform

A single-node event streaming broker written in C++23. It implements a
subset of the Kafka protocol so existing clients can publish and replay
records over TCP.

The broker stores each topic in one append-only partition. A consumer can
replay an earlier offset without affecting other consumer groups. If a
producer loses an acknowledgement, it can retry its latest batch in the
same idempotent session without writing it twice.

```text
Kafka clients ⇄ Asio network thread ⇄ Bounded queue ⇄ Broker worker ⇄ Local disk
```

One worker assigns offsets and appends batches in order. This keeps retry
checks and writes together, but a slow disk read can delay other topics.

## Build and test

Requires Linux, CMake 3.25+, a C++23 compiler and Python 3.10+ with
`venv` and `pip`. CMake downloads the C++ dependencies during setup.
If Python lacks `ensurepip`, use `uv venv --seed .venv` for the first step.

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r tests/integration/requirements.txt
cmake -S . -B build -DBUILD_TESTING=ON -DPython3_EXECUTABLE="$PWD/.venv/bin/python"
cmake --build build
ctest --test-dir build --output-on-failure
```

## Publish and replay

Start the broker with an empty data directory.

```sh
./build/broker --topic prices --data-dir ./data
```

In another terminal, use [kcat](https://github.com/edenhill/kcat) to
publish two prices and read them from partition 0.

```sh
printf '65000\n65010\n' | kcat -b 127.0.0.1:9092 -t prices -p 0 -P
kcat -b 127.0.0.1:9092 -t prices -p 0 -C -o 0 -c 2 -f '%o %s\n'
# 0 65000
# 1 65010
```

Stop the broker with Ctrl+C. Restart it with
`./build/broker --data-dir ./data` and repeat the consumer command.
The same prices should appear at the same offsets.

## Current scope

- One broker on loopback and one partition per topic.
- Manual assignment or classic Kafka consumer groups with automatic rebalancing.
  Each topic has one partition, so only one subscriber per group gets it.
- Uncompressed batches. No replication or transactions.
- Acknowledged writes and committed offsets survive a broker process crash.
  A power loss can still erase them.

## Documentation

- [Architecture](docs/architecture.md) covers storage, recovery and idempotent retries.
- [Kafka compatibility](docs/architecture.md#kafka-compatibility) lists API versions and client settings.
- [Broker options](docs/architecture.md#broker-options) lists defaults and retention settings.
- [Testing](docs/testing.md) explains how to reproduce seven failure scenarios.

## Roadmap

- **V1** — Single-node broker (tagged `v1.0.0`)
- **V1.1** — Consumer group coordination (in progress)
- **V2** — Partitioning across brokers, replication and failover
- **V2.5** — Benchmark against Kafka using recorded market data
- **V3** — Order book reconstruction, gap detection and historical replay
