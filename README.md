# Distributed Event Streaming Platform

A Kafka-inspired event streaming platform built from scratch
in modern C++, exploring persistent storage, distributed
systems and low-latency event processing.

## Status

Kafka clients can publish, read and replay records on one broker.
The broker advertises `ApiVersions` (v0–4), `Metadata` (v7), `Produce` (v7),
basic `Fetch` (v4), `ListOffsets` (v2, earliest and latest only),
`FindCoordinator` (v2, consumer groups only), `OffsetCommit` (v5),
`OffsetFetch` (v4), `CreateTopics` (v4) and `InitProducerId` (v1, non-transactional).
Consumers assign partitions manually.
Acknowledged records and committed offsets survive a broker process crash.

An idempotent producer can retry its latest batch after a broker
restart, even if retention removed the records.
See the [V1 architecture](docs/architecture.md).

## Build and test

Requires Linux, CMake 3.25 or newer and a C++23 compiler. CMake downloads
standalone Asio, Google CRC32C and GoogleTest during configuration.
The integration tests use pytest and confluent-kafka with Python 3.10 or
newer. If Python lacks `ensurepip`, use `uv venv --seed .venv` for the first step.

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r tests/integration/requirements.txt
cmake -S . -B build -DBUILD_TESTING=ON -DPython3_EXECUTABLE="$PWD/.venv/bin/python"
cmake --build build
ctest --test-dir build --output-on-failure
```

See [Testing the V1 broker](docs/testing.md) for the seven failure scenarios and how to reproduce them.

Add `-L unit` or `-L integration` to the CTest command to run one suite.
To build only the broker, skip the Python setup and configure with
`cmake -S . -B build -DBUILD_TESTING=OFF`.

## Try it locally

Start with an empty data directory. Each topic has one partition (0) led by broker 1.

```sh
./build/broker --topic prices --topic trades --data-dir ./data
```

In another terminal, use `kcat` to publish two prices and read them back.

```sh
printf '65000\n65010\n' | kcat -b 127.0.0.1:9092 -t prices -p 0 -P
kcat -b 127.0.0.1:9092 -t prices -p 0 -C -o 0 -c 2 -f '%o %s\n'
# 0 65000
# 1 65010
```

Stop the broker with Ctrl+C and restart it with `./build/broker --data-dir ./data`.
The broker reopens existing topics without `--topic`. Run the
consumer again to replay both records. Use `-o 1 -c 1` to read only the
second record. The next price gets offset 2.

To add a topic while the broker is running, use a Kafka admin client.
With the test dependencies installed, run this in the virtual environment.

```python
from confluent_kafka.admin import AdminClient, NewTopic

admin = AdminClient({"bootstrap.servers": "127.0.0.1:9092"})
admin.create_topics([NewTopic("quotes", 1, 1)])["quotes"].result(timeout=5)
```

At startup the broker checks the Linux open file limit (`ulimit -n`).
It lowers the topic limit when needed to leave room for connections and
internal files. If existing topics exceed the effective limit, startup
stops before opening their logs. Raise the file limit or adjust
`--max-topics` and `--max-connections` as needed.

Each partition stores batches in segment files named after their first offset,
such as `data/prices-0/00000000000000000000.log`. The broker starts a new file
before the next batch would exceed `--segment-bytes`. A larger batch gets its
own file.

On restart, the broker removes an incomplete final batch from the newest
segment. Detected corruption stops startup. A power loss can still erase
acknowledged records.

Retention is off by default. Setting `--retention-bytes` **permanently deletes
old segments** on startup and after writes, even if a consumer is behind.
The limit applies to every partition in the data directory, including rediscovered topics. The active segment stays
even if it exceeds the limit. For example, `--segment-bytes 1048576
--retention-bytes 10485760` targets 10 MiB per partition with 1 MiB segments.
Remaining offsets stay unchanged. Fetching an expired offset returns
`OFFSET_OUT_OF_RANGE`.

With `kcat`, use `-o beginning` to replay from the first retained record or
`-o end` to wait for new records. Both work after old segments expire.

Use uncompressed batches. For idempotent publishing with `librdkafka`,
set `enable.idempotence=true` and `max.in.flight.requests.per.connection=1`.
The broker recognizes retries of the latest batch per producer and partition.
The [producer test](tests/integration/test_kafka_producer.py) drops an
acknowledgement and checks that the retry keeps the original offset.

Fetch returns immediately, even when no records are available.

To resume after a restart, commit the next offset to read and reuse the
same group ID. Assign the partition without specifying a starting offset.
Set `auto.offset.reset=earliest` to start at the first available record
when there is no valid commit. See the [consumer restart test](tests/integration/test_consumer_resume.py).

Consumer group IDs must be 1–255 bytes. Split explicit requests into at
most 100 topic entries and 100 total partition entries per request.
Repeated topic-partition pairs or excessive entry counts close the
connection before any writes. These limits apply even if you raise
`--max-topics`.

Commit metadata must be empty or null. The broker reserves
`__consumer_offsets` for these commits.

For transport tests, start the broker with `--framed-echo` for length-prefixed
messages or `--raw-echo` for plain text.

| Option | Default | Meaning |
|---|---:|---|
| `--port` | 9092 | Loopback port. Use 0 to choose a free port. |
| `--topic` | None | Create or open a topic at startup. Repeat for more topics. |
| `--data-dir` | `./data` | Root directory for partition logs. |
| `--max-topics` | 100 | Maximum number of distinct user topics, including stored topics. |
| `--max-connections` | 128 | Maximum active clients |
| `--max-frame-bytes` | 1048576 | Maximum payload size |
| `--segment-bytes` | 134217728 | Target file size per segment (128 MiB) |
| `--retention-bytes` | Unlimited | Positive byte limit per partition. Removes oldest sealed segments first. |
| `--index-interval-bytes` | 4096 | Minimum bytes between indexed batch starts. Larger values save memory but increase scanning. |
| `--queue-depth` | 32 | Maximum requests submitted to the worker at once |
| `--timeout-ms` | 30000 | Deadline per header read, body read or write |

## Roadmap

- [ ] V1 — Single-node streaming broker
- [ ] V1.1 — Performance benchmarking
- [ ] V2 — Distributed streaming and fault tolerance
- [ ] V3 — Financial market data processing
